//! The registered metrics, and one scheduler's series of them.
//!
//! A metric's series on a scheduler are a map from a tags map's `TagId` to
//! the series' value. A shard holds the maps of every metric as `Series`,
//! which is where a metric's `Kind` points.

use crate::atoms;
use crate::distribution::{self, Layout, Layouts, Totals};
use crate::error::StorageError;
use crate::measurement::Measurement;
use crate::shard::Batch;
use crate::tags::{entry_size, IdMap, TagId, TagIds, TAG_ID_BITS};
use crate::tally::Total;
use parking_lot::Mutex;
use rustler::types::tuple::get_tuple;
use rustler::{Atom, Encoder as _, Env, Term};
use std::mem::size_of;
use std::sync::Arc;
use std::time::Instant;

/// The registered metrics, indexed by Peep's metric id.
pub struct Metrics {
    kinds: Box<[Kind]>,
    layouts: Layouts,
    slots: Slots,
}

/// What a metric stores, and the slot of its map among the maps of that value
/// type in each scheduler's `Series`.
pub enum Kind {
    Counter(usize),
    Sum(usize),
    LastValue(usize),
    Distribution(usize, Arc<Layout>),
}

/// How many metrics store each type of value.
#[derive(Clone, Copy, Default)]
struct Slots {
    totals: usize,
    last_values: usize,
    distributions: usize,
}

/// A `last_value` timestamp and measurement. The OS clock rather than
/// `enif_monotonic_time`, which adds ERTS's time correction: ordering samples
/// needs only a clock that is monotonic across threads.
pub type LastValue = Mutex<(Instant, Measurement)>;

impl Metrics {
    /// Decodes Peep's tuple of metric structs, in metric id order.
    pub fn decode(ids_to_metrics: Term) -> Result<Self, StorageError> {
        let mut layouts = Layouts::default();
        let mut slots = Slots::default();

        let kinds = get_tuple(ids_to_metrics)
            .map_err(|_| StorageError::BadArgument("ids_to_metrics must be a tuple"))?
            .into_iter()
            .map(|metric| Kind::decode(metric, &mut layouts, &mut slots))
            .collect::<Result<_, _>>()?;

        Ok(Metrics {
            kinds,
            layouts,
            slots,
        })
    }

    pub fn kinds(&self) -> impl Iterator<Item = &Kind> {
        self.kinds.iter()
    }

    /// Stores one sample of metric `id` under the batch's tags map at
    /// `tag_idx`. The tags map is resolved only once the value is valid, so a
    /// rejected sample stores no tags.
    #[inline]
    pub fn record(
        &self,
        batch: &mut Batch,
        id: usize,
        value: Term,
        tag_idx: usize,
    ) -> Result<(), StorageError> {
        match self.kinds.get(id) {
            Some(Kind::Counter(slot)) => batch.upsert(*slot, tag_idx, 1, Total::new, Total::add),
            Some(Kind::Sum(slot)) => {
                let delta = value
                    .decode()
                    .map_err(|_| StorageError::BadMeasurement("sum value must be an integer"))?;

                batch.upsert(*slot, tag_idx, delta, Total::new, Total::add)
            }
            Some(Kind::LastValue(slot)) => {
                // A shard's samples are timestamped one insert at a time, so
                // the sample is never older than the one it replaces.
                let sample = (Instant::now(), Measurement::decode(value)?);
                let apply = |last: &LastValue, sample| *last.lock() = sample;

                batch.upsert(*slot, tag_idx, sample, LastValue::new, apply)
            }
            Some(Kind::Distribution(slot, layout)) => {
                let measurement = Measurement::decode(value)?;
                let sample = (measurement.as_f64(), measurement.rounded()?);
                let make = |sample| {
                    let cell = distribution::Cell::new(layout);
                    cell.record(layout, sample);
                    cell
                };
                let apply = |cell: &distribution::Cell, sample| cell.record(layout, sample);

                batch.upsert(*slot, tag_idx, sample, make, apply)
            }
            None => Err(StorageError::UnknownMetricId(id)),
        }
    }

    pub fn memory(&self) -> usize {
        self.kinds.len() * size_of::<Kind>() + self.layouts.memory()
    }
}

impl Kind {
    fn decode(
        metric: Term,
        layouts: &mut Layouts,
        slots: &mut Slots,
    ) -> Result<Self, StorageError> {
        let struct_name: Atom = metric
            .map_get(rustler::types::atom::__struct__())
            .map_err(|_| StorageError::BadArgument("metric must be a struct"))?
            .decode()
            .map_err(|_| StorageError::BadArgument("__struct__ must be an atom"))?;

        let next = |slots: &mut usize| {
            *slots += 1;
            *slots - 1
        };
        let next_total = |slots: &mut usize| {
            let slot = next(slots);

            if slot < MAX_TOTALS {
                Ok(slot)
            } else {
                Err(StorageError::BadArgument("too many metrics"))
            }
        };

        if struct_name == atoms::metric_counter() {
            Ok(Kind::Counter(next_total(&mut slots.totals)?))
        } else if struct_name == atoms::metric_sum() {
            Ok(Kind::Sum(next_total(&mut slots.totals)?))
        } else if struct_name == atoms::metric_last_value() {
            Ok(Kind::LastValue(next(&mut slots.last_values)))
        } else if struct_name == atoms::metric_distribution() {
            let buckets = metric.map_get(atoms::peep_buckets()).map_err(|_| {
                StorageError::BadArgument("Distribution metric must carry :peep_buckets")
            })?;
            let layout = layouts.intern(buckets)?;

            Ok(Kind::Distribution(next(&mut slots.distributions), layout))
        } else {
            Err(StorageError::BadArgument("unrecognized metric struct"))
        }
    }

    /// Encodes this metric's merged series. A distribution's encoder makes
    /// its bucket keys in `env` up front, to share them across series.
    pub fn encoder<'a>(&self, env: Env<'a>) -> SeriesEncoder<'a> {
        SeriesEncoder {
            buckets: match self {
                Kind::Distribution(_, layout) => Some(distribution::Encoder::new(env, layout)),
                _ => None,
            },
        }
    }
}

/// One scheduler's series of every metric: one table of the counters' and
/// sums' series, and for each other type of value, a map per metric storing
/// that type. A metric's `Kind` holds its slot among the metrics that store
/// the same type.
pub struct Series {
    totals: TotalTable,
    last_values: Box<[IdMap<LastValue>]>,
    distributions: Box<[IdMap<distribution::Cell>]>,
}

/// A series' value, which selects where in `Series` it is stored.
pub trait Stored: Sized {
    fn find(series: &Series, slot: usize, tag_id: TagId) -> Option<&Self>;

    /// Stores the value of a series that `find` did not find.
    fn insert(self, series: &mut Series, slot: usize, tag_id: TagId);
}

impl Stored for Total {
    #[inline]
    fn find(series: &Series, slot: usize, tag_id: TagId) -> Option<&Self> {
        series.totals.find(slot, tag_id)
    }

    fn insert(self, series: &mut Series, slot: usize, tag_id: TagId) {
        series.totals.insert(slot, tag_id, self);
    }
}

impl Stored for LastValue {
    #[inline]
    fn find(series: &Series, slot: usize, tag_id: TagId) -> Option<&Self> {
        series.last_values[slot].get(&tag_id)
    }

    fn insert(self, series: &mut Series, slot: usize, tag_id: TagId) {
        series.last_values[slot].insert(tag_id, self);
    }
}

impl Stored for distribution::Cell {
    #[inline]
    fn find(series: &Series, slot: usize, tag_id: TagId) -> Option<&Self> {
        series.distributions[slot].get(&tag_id)
    }

    fn insert(self, series: &mut Series, slot: usize, tag_id: TagId) {
        series.distributions[slot].insert(tag_id, self);
    }
}

/// A counter's or a sum's series.
struct Entry {
    /// The metric's slot above `TAG_ID_BITS`, and the tags map's id below.
    key: u64,
    total: Total,
}

const VACANT: u64 = u64::MAX;

/// The most slots a `TotalTable` has keys for. The last one would make `VACANT`.
const MAX_TOTALS: usize = (1 << (u64::BITS - TAG_ID_BITS)) - 1;

const MIN_ENTRIES: usize = 16;

/// Every counter's and sum's series on one scheduler: a hash table probed
/// linearly and at most half full, so that finding a series usually reads
/// one cache line of it. A map per metric reads three: the map, its control
/// bytes and a bucket.
#[repr(C)]
struct TotalTable {
    /// None, or a power of two of them.
    entries: Box<[Entry]>,
    len: usize,
    /// The tag ids each slot has a series under, which is how a scrape finds
    /// a metric's series.
    ids: Box<[Vec<TagId>]>,
}

impl TotalTable {
    fn new(slots: usize) -> Self {
        TotalTable {
            entries: Box::default(),
            len: 0,
            ids: (0..slots).map(|_| Vec::new()).collect(),
        }
    }

    #[inline]
    fn key(slot: usize, tag_id: TagId) -> u64 {
        (slot as u64) << TAG_ID_BITS | tag_id
    }

    /// Where the search for a key starts, before masking. Slots and tag ids
    /// count up from zero, so this spreads them.
    #[inline]
    fn home(key: u64) -> usize {
        let product = u128::from(key) * 0x9E37_79B9_7F4A_7C15;

        ((product as u64) ^ ((product >> 64) as u64)) as usize
    }

    #[inline]
    fn find(&self, slot: usize, tag_id: TagId) -> Option<&Total> {
        let key = Self::key(slot, tag_id);
        let mask = self.entries.len().wrapping_sub(1);
        let mut index = Self::home(key) & mask;

        // A table with no entries has none at any index.
        while let Some(entry) = self.entries.get(index) {
            if entry.key == key {
                return Some(&entry.total);
            }
            if entry.key == VACANT {
                return None;
            }
            index = (index + 1) & mask;
        }
        None
    }

    fn insert(&mut self, slot: usize, tag_id: TagId, total: Total) {
        if 2 * (self.len + 1) > self.entries.len() {
            let grown = (2 * self.entries.len()).max(MIN_ENTRIES);
            let entries = std::mem::replace(&mut self.entries, Self::vacant(grown));

            for entry in entries
                .into_vec()
                .into_iter()
                .filter(|entry| entry.key != VACANT)
            {
                self.place(entry);
            }
        }

        self.place(Entry {
            key: Self::key(slot, tag_id),
            total,
        });
        self.len += 1;
        self.ids[slot].push(tag_id);
    }

    /// Puts `entry` in a table that has room for it.
    fn place(&mut self, entry: Entry) {
        let mask = self.entries.len() - 1;
        let mut index = Self::home(entry.key) & mask;

        while self.entries[index].key != VACANT {
            index = (index + 1) & mask;
        }
        self.entries[index] = entry;
    }

    /// Rebuilds the table from the series that aren't under the doomed ids.
    /// Linear probing finds a series only if no entry before it was vacated.
    fn remove(&mut self, doomed: &TagIds) {
        for ids in self.ids.iter_mut() {
            ids.retain(|tag_id| !doomed.contains(tag_id));
        }

        let kept: Vec<Entry> = std::mem::take(&mut self.entries)
            .into_vec()
            .into_iter()
            .filter(|entry| entry.key != VACANT)
            .filter(|entry| !doomed.contains(&(entry.key & ((1 << TAG_ID_BITS) - 1))))
            .collect();

        self.len = kept.len();
        if self.len > 0 {
            self.entries = Self::vacant((2 * self.len).next_power_of_two().max(MIN_ENTRIES));
            kept.into_iter().for_each(|entry| self.place(entry));
        }
    }

    fn vacant(len: usize) -> Box<[Entry]> {
        (0..len)
            .map(|_| Entry {
                key: VACANT,
                total: Total::new(0),
            })
            .collect()
    }

    /// Per series rather than by allocated entries, as `entry_size` counts.
    fn memory(&self) -> usize {
        let ids: usize = self.ids.iter().map(Vec::len).sum();

        size_of_val(&*self.ids) + self.len * size_of::<Entry>() + ids * size_of::<TagId>()
    }
}

impl Series {
    pub fn new(metrics: &Metrics) -> Self {
        fn maps<V>(len: usize) -> Box<[IdMap<V>]> {
            (0..len).map(|_| IdMap::default()).collect()
        }

        Series {
            totals: TotalTable::new(metrics.slots.totals),
            last_values: maps(metrics.slots.last_values),
            distributions: maps(metrics.slots.distributions),
        }
    }

    /// Calls `f` with each series of a metric.
    pub fn scan(&self, kind: &Kind, mut f: impl FnMut(TagId, Sample)) {
        match kind {
            Kind::Counter(slot) | Kind::Sum(slot) => {
                for tag_id in &self.totals.ids[*slot] {
                    if let Some(total) = self.totals.find(*slot, *tag_id) {
                        f(*tag_id, Sample::Count(total.get()));
                    }
                }
            }
            Kind::LastValue(slot) => {
                for (tag_id, last) in &self.last_values[*slot] {
                    f(*tag_id, Sample::LastValue(*last.lock()));
                }
            }
            Kind::Distribution(slot, _) => {
                for (tag_id, cell) in &self.distributions[*slot] {
                    f(*tag_id, Sample::Distribution(cell));
                }
            }
        }
    }

    /// The number of series of a metric.
    pub fn count(&self, kind: &Kind) -> usize {
        match kind {
            Kind::Counter(slot) | Kind::Sum(slot) => self.totals.ids[*slot].len(),
            Kind::LastValue(slot) => self.last_values[*slot].len(),
            Kind::Distribution(slot, _) => self.distributions[*slot].len(),
        }
    }

    /// Drops every metric's series under the doomed ids.
    pub fn remove(&mut self, doomed: &TagIds) {
        /// Walks whichever of `doomed` and a metric's series is smaller.
        fn remove<V>(maps: &mut [IdMap<V>], doomed: &TagIds) {
            for map in maps {
                if doomed.len() < map.len() {
                    for tag_id in doomed {
                        map.remove(tag_id);
                    }
                } else {
                    map.retain(|tag_id, _| !doomed.contains(tag_id));
                }
            }
        }

        self.totals.remove(doomed);
        remove(&mut self.last_values, doomed);
        remove(&mut self.distributions, doomed);
    }

    /// The number of series, and the memory they and their maps take.
    pub fn size(&self) -> (usize, usize) {
        fn size<V>(maps: &[IdMap<V>], heap_size: impl Fn(&V) -> usize) -> (usize, usize) {
            let mut series = 0;
            let mut memory = std::mem::size_of_val(maps);

            for map in maps {
                series += map.len();
                memory += map.len() * entry_size::<TagId, V>();
                memory += map.values().map(&heap_size).sum::<usize>();
            }

            (series, memory)
        }

        let sizes = [
            (self.totals.len, self.totals.memory()),
            size(&self.last_values, |_| 0),
            size(&self.distributions, distribution::Cell::heap_size),
        ];

        sizes.iter().fold((0, 0), |(series, memory), size| {
            (series + size.0, memory + size.1)
        })
    }
}

/// A series' value on one scheduler, as a scrape reads it.
pub enum Sample<'a> {
    Count(i64),
    LastValue((Instant, Measurement)),
    Distribution(&'a distribution::Cell),
}

/// A series' value merged across schedulers.
pub enum Merged {
    Count(i64),
    LastValue((Instant, Measurement)),
    Distribution(Totals),
}

impl Merged {
    pub fn new(sample: Sample) -> Self {
        match sample {
            Sample::Count(count) => Merged::Count(count),
            Sample::LastValue(last) => Merged::LastValue(last),
            Sample::Distribution(cell) => Merged::Distribution(Totals::new(cell)),
        }
    }

    /// Counts and sums add, and the newer last value wins. A metric's samples
    /// are all of one kind, so mismatched kinds don't occur.
    pub fn add(&mut self, sample: Sample) {
        match (self, sample) {
            (Merged::Count(total), Sample::Count(count)) => *total = total.wrapping_add(count),
            (Merged::LastValue(newest), Sample::LastValue(last)) => {
                if last.0 > newest.0 {
                    *newest = last;
                }
            }
            (Merged::Distribution(totals), Sample::Distribution(cell)) => totals.add(cell),
            _ => {}
        }
    }
}

pub struct SeriesEncoder<'a> {
    buckets: Option<distribution::Encoder<'a>>,
}

impl<'a> SeriesEncoder<'a> {
    pub fn encode(&mut self, env: Env<'a>, merged: &Merged) -> Result<Term<'a>, StorageError> {
        match (merged, &mut self.buckets) {
            (Merged::Count(total), _) => Ok(total.encode(env)),
            (Merged::LastValue((_, value)), _) => Ok(value.encode(env)),
            (Merged::Distribution(totals), Some(buckets)) => buckets.encode(env, totals),
            (Merged::Distribution(_), None) => {
                Err(StorageError::MapBuildFailed("distribution without buckets"))
            }
        }
    }
}
