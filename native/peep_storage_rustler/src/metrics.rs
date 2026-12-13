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
use crate::tags::{entry_size, IdMap, TagId, TagIds};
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

        if struct_name == atoms::metric_counter() {
            Ok(Kind::Counter(next(&mut slots.totals)))
        } else if struct_name == atoms::metric_sum() {
            Ok(Kind::Sum(next(&mut slots.totals)))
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

/// One scheduler's series of every metric: for each type of value, a map per
/// metric storing that type, at the slot in the metric's `Kind`.
pub struct Series {
    totals: Box<[IdMap<Total>]>,
    last_values: Box<[IdMap<LastValue>]>,
    distributions: Box<[IdMap<distribution::Cell>]>,
}

/// A series' value, which selects the maps of `Series` it is stored in.
pub trait Stored: Sized {
    fn maps(series: &Series) -> &[IdMap<Self>];

    fn maps_mut(series: &mut Series) -> &mut [IdMap<Self>];

    /// The memory the value owns outside itself.
    fn heap_size(&self) -> usize {
        0
    }
}

impl Stored for Total {
    fn maps(series: &Series) -> &[IdMap<Self>] {
        &series.totals
    }

    fn maps_mut(series: &mut Series) -> &mut [IdMap<Self>] {
        &mut series.totals
    }
}

impl Stored for LastValue {
    fn maps(series: &Series) -> &[IdMap<Self>] {
        &series.last_values
    }

    fn maps_mut(series: &mut Series) -> &mut [IdMap<Self>] {
        &mut series.last_values
    }
}

impl Stored for distribution::Cell {
    fn maps(series: &Series) -> &[IdMap<Self>] {
        &series.distributions
    }

    fn maps_mut(series: &mut Series) -> &mut [IdMap<Self>] {
        &mut series.distributions
    }

    fn heap_size(&self) -> usize {
        distribution::Cell::heap_size(self)
    }
}

impl Series {
    pub fn new(metrics: &Metrics) -> Self {
        fn maps<V>(len: usize) -> Box<[IdMap<V>]> {
            (0..len).map(|_| IdMap::default()).collect()
        }

        Series {
            totals: maps(metrics.slots.totals),
            last_values: maps(metrics.slots.last_values),
            distributions: maps(metrics.slots.distributions),
        }
    }

    /// Calls `f` with each series of a metric.
    pub fn scan(&self, kind: &Kind, mut f: impl FnMut(TagId, Sample)) {
        match kind {
            Kind::Counter(slot) | Kind::Sum(slot) => {
                for (tag_id, total) in &self.totals[*slot] {
                    f(*tag_id, Sample::Count(total.get()));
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
            Kind::Counter(slot) | Kind::Sum(slot) => self.totals[*slot].len(),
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

        remove(&mut self.totals, doomed);
        remove(&mut self.last_values, doomed);
        remove(&mut self.distributions, doomed);
    }

    /// The number of series, and the memory they and their maps take.
    pub fn size(&self) -> (usize, usize) {
        fn size<V: Stored>(maps: &[IdMap<V>]) -> (usize, usize) {
            let mut series = 0;
            let mut memory = std::mem::size_of_val(maps);

            for map in maps {
                series += map.len();
                memory += map.len() * entry_size::<TagId, V>();
                memory += map.values().map(V::heap_size).sum::<usize>();
            }

            (series, memory)
        }

        let sizes = [
            size(&self.totals),
            size(&self.last_values),
            size(&self.distributions),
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
