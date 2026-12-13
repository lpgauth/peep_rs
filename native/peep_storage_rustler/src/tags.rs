//! Tags maps, stored once per scheduler and shared by every metric.
//!
//! Each scheduler has a tag table that stores each tags map inserted on it
//! once, under a `TagId`, and metrics key their series by that id. Ids are
//! never reused, so an id names one tags map for its table's lifetime, and a
//! prune keeps the survivors' ids.
//!
//! A table is part of its scheduler's shard, whose lock guards it.

use crate::ffi::terms_identical;
use crate::term_store::TermStore;
use hashbrown::hash_map::HashMap;
use hashbrown::HashSet;
use rustler::sys::ErlNifTerm;
use rustler::types::map::MapIterator;
use rustler::{Env, Term};
use std::hash::{BuildHasherDefault, Hash, Hasher};
use std::mem::size_of;

/// Identifies a tags map within one scheduler's tag table.
pub type TagId = u64;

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

/// The tags maps inserted on one scheduler.
pub struct TagTable {
    store: TermStore,
    ids: TagsMap<TagId>,
    tags: IdMap<TagsKey>,
    next_id: TagId,
}

impl TagTable {
    pub fn new() -> Self {
        TagTable {
            store: TermStore::new(),
            ids: HashMap::default(),
            tags: HashMap::default(),
            next_id: 0,
        }
    }

    /// The id `tags` is stored under, or else the hash to store it under.
    #[inline]
    pub fn find(&self, tags: Term) -> Result<TagId, u64> {
        let hash = tags.hash_internal(0);

        match self
            .ids
            .raw_entry()
            .from_hash(hash, |key| key.matches(tags))
        {
            Some((_, tag_id)) => Ok(*tag_id),
            None => Err(hash),
        }
    }

    /// Stores a tags map that `find` did not find, under the hash it gave.
    pub fn insert(&mut self, hash: u64, tags: Term) -> TagId {
        let key = TagsKey {
            hash,
            term: self.store.store(tags.as_c_arg()),
        };
        let tag_id = self.next_id;
        self.next_id += 1;

        self.ids.insert(key, tag_id);
        self.tags.insert(tag_id, key);
        tag_id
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

        self.ids = self
            .ids
            .values()
            .filter_map(|tag_id| Some((*tags.get(tag_id)?, *tag_id)))
            .collect();
        self.store = store;
        self.tags = tags;
    }

    pub fn memory(&self) -> usize {
        self.ids.len() * entry_size::<TagsKey, TagId>()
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
