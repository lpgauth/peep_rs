//! Tags maps, stored once per scheduler and shared by every metric.
//!
//! Each scheduler has a tag table that stores each tags map inserted on it
//! once, under a `TagId`, and metrics key their series by that id. Ids are
//! never reused, so an id names one tags map for its table's lifetime, and a
//! prune keeps the survivors' ids.
//!
//! A table is part of its scheduler's shard, whose lock guards it.

use crate::error::StorageError;
use crate::ffi::{map_pairs, term_bits, terms_identical};
use crate::term_store::TermStore;
use hashbrown::hash_map::HashMap;
use hashbrown::HashSet;
use rustler::sys::ErlNifTerm;
use rustler::types::map::MapIterator;
use rustler::{Binary, Env, Term};
use std::hash::{BuildHasherDefault, Hash, Hasher};
use std::mem::size_of;

/// Identifies a tags map within one scheduler's tag table.
pub type TagId = u64;

/// The bits an id takes. A table hands out about a million million ids, and
/// then stores no new tags map.
pub const TAG_ID_BITS: u32 = 40;

/// A map keyed by `TagId`.
pub type IdMap<V> = HashMap<TagId, V, IdHashBuilder>;

/// A set of one tag table's ids.
pub type TagIds = HashSet<TagId, IdHashBuilder>;

/// A map keyed by tags maps copied into a NIF call's environment.
pub type TagsMap<V> = HashMap<TagsKey, V, TermHashBuilder>;

/// The size of one entry of a hashbrown map. Counted per entry rather than by
/// allocated capacity, so that every new entry adds to `storage_size`.
pub fn entry_size<K, V>() -> usize {
    size_of::<(K, V)>() + 1
}

/// A tags map's hash and term. The term is either stored in a tag table, and
/// valid while that table's shard is locked, or copied into a NIF call's
/// environment.
#[derive(Clone, Copy)]
pub struct TagsKey {
    hash: u64,
    term: ErlNifTerm,
}

impl TagsKey {
    pub fn hash(&self) -> u64 {
        self.hash
    }

    /// Wraps rather than copies: sound only for a key `TagTable::copy` copied
    /// into this same `env`.
    pub fn term<'a>(&self, env: Env<'a>) -> Term<'a> {
        unsafe { Term::new(env, self.term) }
    }

    /// Whether both keys are the same term, not merely equal ones.
    pub fn is(&self, other: &TagsKey) -> bool {
        self.term == other.term
    }

    fn matches(&self, tags: Term) -> bool {
        terms_identical(self.term, tags.as_c_arg())
    }
}

impl PartialEq for TagsKey {
    fn eq(&self, other: &Self) -> bool {
        terms_identical(self.term, other.term)
    }
}
impl Eq for TagsKey {}

impl Hash for TagsKey {
    fn hash<H: Hasher>(&self, state: &mut H) {
        state.write_u64(self.hash);
    }
}

/// The most pairs of a tags map that has a `Flat` key.
const FLAT_PAIRS: usize = 4;

/// The longest binary value of a tags map that has a `Flat` key, in words.
const FLAT_BINARY_WORDS: usize = 2;

/// The words of the largest `Flat` key: its header, then each pair's key and
/// value.
const FLAT_WORDS: usize = 1 + FLAT_PAIRS * (1 + FLAT_BINARY_WORDS);

const FLAT_ATOM: u64 = 1;
const FLAT_INTEGER: u64 = 2;
/// Plus the binary's size.
const FLAT_BINARY: u64 = 3;

/// A tags map of at most `FLAT_PAIRS` atom keys whose values are atoms,
/// integers that fit in 64 bits or binaries of at most `FLAT_BINARY_WORDS`
/// words, which is what most tags maps are, flattened into words: a header,
/// then each pair's key and value in the map's iteration order. The header
/// holds the number of pairs and each value's kind, so two such maps are
/// identical exactly when their words are equal, and one is found by its
/// words. That takes a few short calls into ERTS, where `enif_hash` and
/// `enif_is_identical` on the map take longer than the rest of an insert.
#[derive(Clone, Copy)]
pub struct Flat {
    /// The header's lowest byte is the number of pairs, the next ones are
    /// each value's kind, and its highest is the number of words in use.
    words: [u64; FLAT_WORDS],
}

impl Flat {
    /// Flattens `tags` into `self`, if it is a map that has a `Flat` key.
    ///
    /// In place, and then hashed and compared a word at a time: a copy or a
    /// comparison wider than the words just written stalls on store
    /// forwarding, which costs more than the lookup.
    #[inline]
    fn read(&mut self, tags: Term) -> bool {
        let Ok(pairs) = tags.map_size() else {
            return false;
        };
        if pairs > FLAT_PAIRS {
            return false;
        }

        let words = &mut self.words;
        let mut used = 1;
        let mut header = pairs as u64;

        let flat = pairs == 0
            || map_pairs(tags, pairs, |index, name, value| {
                // Most values are integers, then atoms.
                let (kind, value, len) = if let Ok(integer) = value.decode::<i64>() {
                    (FLAT_INTEGER, [integer as u64, 0], 1)
                } else if value.is_atom() {
                    (FLAT_ATOM, [term_bits(value.as_c_arg()), 0], 1)
                } else {
                    match Binary::from_term(value) {
                        Ok(binary) if binary.len() <= 8 * FLAT_BINARY_WORDS => (
                            FLAT_BINARY + binary.len() as u64,
                            binary_words(binary.as_slice()),
                            binary.len().div_ceil(8),
                        ),
                        _ => return false,
                    }
                };

                words[used] = term_bits(name.as_c_arg());
                // The second word is overwritten or left unused when the
                // value takes one.
                words[used + 1] = value[0];
                words[used + 2] = value[1];
                used += 1 + len;
                header |= kind << (8 * (index + 1));
                name.is_atom()
            });

        words[0] = header | (used as u64) << 56;
        flat
    }

    fn used(&self) -> &[u64] {
        let used = (self.words[0] >> 56) as usize;
        &self.words[..used.min(FLAT_WORDS)]
    }
}

/// A binary's bytes as words, padded with zeros.
fn binary_words(bytes: &[u8]) -> [u64; FLAT_BINARY_WORDS] {
    let mut words = [0; FLAT_BINARY_WORDS];

    for (word, chunk) in words.iter_mut().zip(bytes.chunks(8)) {
        for (index, byte) in chunk.iter().enumerate() {
            *word |= u64::from(*byte) << (8 * index);
        }
    }
    words
}

impl PartialEq for Flat {
    fn eq(&self, other: &Self) -> bool {
        // Equal headers use as many words.
        self.words[0] == other.words[0] && self.used().iter().eq(other.used())
    }
}
impl Eq for Flat {}

impl Hash for Flat {
    fn hash<H: Hasher>(&self, state: &mut H) {
        let words = self.used();
        // SAFETY: any word is eight bytes.
        let bytes = unsafe { std::slice::from_raw_parts(words.as_ptr().cast(), 8 * words.len()) };

        // One write, where a write per word has the hasher buffer each.
        state.write(bytes);
    }
}

/// A tags map `TagTable::find` did not find, with what finding it took.
pub enum Absent {
    Flat(Flat),
    /// The map's hash.
    Deep(u64),
}

/// The tags maps inserted on one scheduler.
pub struct TagTable {
    store: TermStore,
    /// The ids of the tags maps with a `Flat` key.
    flat: HashMap<Flat, TagId>,
    /// The ids of the others, found by their terms.
    ids: TagsMap<TagId>,
    tags: IdMap<TagsKey>,
    next_id: TagId,
}

impl TagTable {
    pub fn new() -> Self {
        TagTable {
            store: TermStore::new(),
            flat: HashMap::default(),
            ids: HashMap::default(),
            tags: HashMap::default(),
            next_id: 0,
        }
    }

    /// The id `tags` is stored under.
    #[inline]
    pub fn find(&self, tags: Term) -> Result<TagId, Absent> {
        let mut flat = Flat {
            words: [0; FLAT_WORDS],
        };

        if flat.read(tags) {
            return match self.flat.get(&flat) {
                Some(tag_id) => Ok(*tag_id),
                None => Err(Absent::Flat(flat)),
            };
        }

        let hash = tags.hash_internal(0);

        match self
            .ids
            .raw_entry()
            .from_hash(hash, |key| key.matches(tags))
        {
            Some((_, tag_id)) => Ok(*tag_id),
            None => Err(Absent::Deep(hash)),
        }
    }

    /// Stores a tags map that `find` did not find.
    pub fn insert(&mut self, absent: Absent, tags: Term) -> Result<TagId, StorageError> {
        if self.next_id >> TAG_ID_BITS != 0 {
            return Err(StorageError::BadArgument("no id left for a new tags map"));
        }

        // A scrape merges the schedulers' tags maps by their hashes.
        let hash = match absent {
            Absent::Flat(_) => tags.hash_internal(0),
            Absent::Deep(hash) => hash,
        };
        let key = TagsKey {
            hash,
            term: self.store.store(tags.as_c_arg()),
        };
        let tag_id = self.next_id;
        self.next_id += 1;

        match absent {
            Absent::Flat(flat) => self.flat.insert(flat, tag_id),
            Absent::Deep(_) => self.ids.insert(key, tag_id),
        };
        self.tags.insert(tag_id, key);
        Ok(tag_id)
    }

    pub fn get(&self, tag_id: TagId) -> Option<TagsKey> {
        self.tags.get(&tag_id).copied()
    }

    /// Copies a tags map from `get` into `env`.
    pub fn copy(&self, env: Env, key: &TagsKey) -> TagsKey {
        TagsKey {
            hash: key.hash,
            term: self.store.copy_out(env, key.term).as_c_arg(),
        }
    }

    /// The ids of the tags maps matching one of `patterns`. Copies each stored
    /// tags map into the patterns' environment to match it.
    pub fn matching(&self, patterns: &[Term]) -> TagIds {
        let Some(env) = patterns.first().map(|pattern| pattern.get_env()) else {
            return HashSet::default();
        };

        self.tags
            .iter()
            .filter(|(_, key)| {
                let tags = self.store.copy_out(env, key.term);

                patterns.iter().any(|pattern| {
                    MapIterator::new(*pattern).is_some_and(|mut pairs| {
                        pairs.all(|(name, value)| {
                            tags.map_get(name).is_ok_and(|found| found == value)
                        })
                    })
                })
            })
            .map(|(tag_id, _)| *tag_id)
            .collect()
    }

    /// The store has no per-term free, so reclaiming means copying the
    /// survivors into a fresh one and dropping the old. Survivors keep their
    /// ids, so the metrics' entries for them stay valid.
    pub fn remove(&mut self, doomed: &TagIds) {
        let mut store = TermStore::new();
        let mut tags = HashMap::with_capacity_and_hasher(self.tags.len(), IdHashBuilder::default());

        for (tag_id, key) in self.tags.iter() {
            if doomed.contains(tag_id) {
                continue;
            }

            let moved = TagsKey {
                hash: key.hash,
                term: store.store(key.term),
            };
            tags.insert(*tag_id, moved);
        }

        self.flat.retain(|_, tag_id| !doomed.contains(tag_id));
        self.ids = self
            .ids
            .values()
            .filter_map(|tag_id| Some((*tags.get(tag_id)?, *tag_id)))
            .collect();
        self.store = store;
        self.tags = tags;
    }

    pub fn memory(&self) -> usize {
        self.flat.len() * entry_size::<Flat, TagId>()
            + self.ids.len() * entry_size::<TagsKey, TagId>()
            + self.tags.len() * entry_size::<TagId, TagsKey>()
            + self
                .tags
                .values()
                .map(|key| self.store.size_of(key.term))
                .sum::<usize>()
    }
}

#[derive(Default)]
pub struct TermPassthroughHasher(u64);

impl Hasher for TermPassthroughHasher {
    fn finish(&self) -> u64 {
        self.0
    }

    fn write(&mut self, _bytes: &[u8]) {
        unreachable!("TagsKey is the only key type, and it hashes via write_u64")
    }

    fn write_u64(&mut self, value: u64) {
        self.0 = value;
    }
}

pub type TermHashBuilder = BuildHasherDefault<TermPassthroughHasher>;

/// `TagId`s are sequential, so spread them across the bits hashbrown uses.
#[derive(Default)]
pub struct IdHasher(u64);

impl Hasher for IdHasher {
    fn finish(&self) -> u64 {
        self.0
    }

    fn write(&mut self, _bytes: &[u8]) {
        unreachable!("TagId is the only key type, and it hashes via write_u64")
    }

    fn write_u64(&mut self, value: u64) {
        self.0 = value.wrapping_mul(0x9E37_79B9_7F4A_7C15);
    }
}

pub type IdHashBuilder = BuildHasherDefault<IdHasher>;
