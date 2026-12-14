//! The storage's data, split by scheduler. A scheduler's shard holds the tags
//! maps inserted on it and every metric's series under them, behind one lock:
//!
//! - An insert stores an event's samples through a `Batch`, which owns its
//!   scheduler's shard. One insert at a time stores into a shard, which is
//!   what lets it add to a tally without an atomic add. Owning a shard
//!   doesn't exclude its readers, so a scrape never holds up an insert into
//!   series that exist. A new tags map or series waits for the readers to
//!   leave, and the batch still owns the shard, so no prune runs between
//!   interning a tags map and storing its samples.
//! - A prune owns a shard while it removes tags maps and every metric's
//!   series under them, so no insert stores under an id that is gone.
//! - A scrape and `storage_size` read a shard, so every id they meet is
//!   still in the shard's tag table.

use crate::error::StorageError;
use crate::ffi::TupleElements;
use crate::metrics::{Kind, Metrics, Series, Stored};
use crate::owned::{Owned, Owner, Reader};
use crate::per_scheduler::PerScheduler;
use crate::tags::{TagId, TagTable};
use rustler::Term;

pub struct Shards {
    shards: PerScheduler<Owned<Shard>>,
}

/// One scheduler's tags maps and series.
pub struct Shard {
    pub tags: TagTable,
    pub series: Series,
}

impl Shards {
    pub fn new(metrics: &Metrics) -> Self {
        Shards {
            shards: PerScheduler::new(|| {
                Owned::new(Shard {
                    tags: TagTable::new(),
                    series: Series::new(metrics),
                })
            }),
        }
    }

    /// Starts storing one event's samples on the calling scheduler.
    /// `tag_results` is the event's tuple of tags maps.
    #[inline]
    pub fn batch<'s, 'a>(&'s self, tag_results: Term<'a>) -> Result<Batch<'s, 'a>, StorageError> {
        let tags = TupleElements::new(tag_results)
            .ok_or(StorageError::BadArgument("tag_results must be a tuple"))?;

        Ok(Batch {
            shard: self.shards.current().own(),
            tags,
            tag_ids: [UNRESOLVED; 8],
        })
    }

    /// Each scheduler's shard, locked for reading as the iterator reaches it.
    pub fn readers(&self) -> impl Iterator<Item = Reader<'_, Shard>> {
        self.shards.iter().map(|shard| shard.read())
    }

    /// Removes every tags map matching one of `patterns`, and every metric's
    /// series under it.
    ///
    /// Matching only reads a shard, so one with no match never blocks
    /// inserts. Ids are never reused, so the matches still name the same tags
    /// maps once the shard is owned; one that a concurrent prune removed in
    /// between is skipped.
    pub fn prune(&self, patterns: &[Term]) {
        for shard in self.shards.iter() {
            let doomed = shard.read().tags.matching(patterns);
            if doomed.is_empty() {
                continue;
            }

            shard.own().with_mut(|shard| {
                shard.series.remove(&doomed);
                shard.tags.remove(&doomed);
            });
        }
    }

    /// The most series a metric has on any one scheduler.
    pub fn largest(&self, kind: &Kind) -> usize {
        self.readers()
            .map(|shard| shard.series.count(kind))
            .max()
            .unwrap_or(0)
    }

    /// The number of series, counting a series once per scheduler it is on,
    /// and the memory the shards take.
    pub fn size(&self) -> (usize, usize) {
        let mut size = 0;
        let mut memory = self.shards.memory();

        for shard in self.readers() {
            let (series, bytes) = shard.series.size();

            size += series;
            memory += bytes + shard.tags.memory();
        }

        (size, memory)
    }

    pub fn len(&self) -> usize {
        self.shards.len()
    }
}

/// A `Batch`'s cached id of a tags map it hasn't resolved. Ids count up from
/// zero, so none gets this far.
const UNRESOLVED: TagId = TagId::MAX;

/// One event's samples being stored on one scheduler. Owns the scheduler's
/// shard until dropped.
pub struct Batch<'s, 'a> {
    shard: Owner<'s, Shard>,
    tags: TupleElements<'a>,
    /// An event's metrics usually share a tags map, so each `tag_idx` is
    /// resolved to a `TagId` once. A `tag_idx` past the end is resolved per
    /// sample.
    tag_ids: [TagId; 8],
}

impl Batch<'_, '_> {
    /// Stores a sample in the series of the event's tags map at `tag_idx`,
    /// among the series of the metric at `slot`: `apply` adds it to the
    /// series' value, or `make` builds the value of a new series from it.
    #[inline]
    pub fn upsert<V: Stored, S>(
        &mut self,
        slot: usize,
        tag_idx: usize,
        sample: S,
        make: impl FnOnce(S) -> V,
        apply: impl FnOnce(&V, S),
    ) -> Result<(), StorageError> {
        let tag_id = self.tag_id(tag_idx)?;

        match V::find(&self.shard.series, slot, tag_id) {
            Some(value) => apply(value, sample),
            None => self.insert(slot, tag_id, make(sample)),
        }
        Ok(())
    }

    #[cold]
    #[inline(never)]
    fn insert<V: Stored>(&mut self, slot: usize, tag_id: TagId, value: V) {
        self.shard
            .with_mut(|shard| value.insert(&mut shard.series, slot, tag_id));
    }

    /// The id of the event's tags map at `tag_idx`, interning it if it is new.
    #[inline]
    fn tag_id(&mut self, tag_idx: usize) -> Result<TagId, StorageError> {
        match self.tag_ids.get(tag_idx) {
            Some(&tag_id) if tag_id != UNRESOLVED => Ok(tag_id),
            _ => self.resolve(tag_idx),
        }
    }

    /// Kept out of line, so a cached lookup doesn't pay for interning's
    /// register saves.
    #[inline(never)]
    fn resolve(&mut self, tag_idx: usize) -> Result<TagId, StorageError> {
        let tags = self
            .tags
            .get(tag_idx)
            .ok_or(StorageError::BadTagIndex(tag_idx))?;

        let tag_id = match self.shard.tags.find(tags) {
            Ok(tag_id) => tag_id,
            Err(absent) => self
                .shard
                .with_mut(|shard| shard.tags.insert(absent, tags))?,
        };

        if let Some(cached) = self.tag_ids.get_mut(tag_idx) {
            *cached = tag_id;
        }
        Ok(tag_id)
    }
}
