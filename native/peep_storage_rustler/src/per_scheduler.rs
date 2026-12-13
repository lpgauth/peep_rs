//! One value per scheduler thread, each on its own cache line, so threads
//! working on their own values never contend.

use crate::ffi::scheduler_count;
use std::cell::Cell;
use std::mem::size_of;
use std::sync::atomic::{AtomicUsize, Ordering};

// Matches crossbeam_utils::CachePadded for x86_64 and aarch64
#[repr(align(128))]
struct CachePadded<T>(T);

/// One value per scheduler.
pub struct PerScheduler<T> {
    values: Box<[CachePadded<T>]>,
}

thread_local! {
    /// The calling thread's index into every `PerScheduler`, out of range
    /// until `assign` gives it one.
    static INDEX: Cell<usize> = const { Cell::new(usize::MAX) };
}

impl<T> PerScheduler<T> {
    pub fn new(mut make: impl FnMut() -> T) -> Self {
        let values = (0..scheduler_count().max(1))
            .map(|_| CachePadded(make()))
            .collect();
        PerScheduler { values }
    }

    /// The calling scheduler thread's value. The thread is looked up in the
    /// NIF rather than in `resolve/1`, because a process can migrate to
    /// another scheduler between the two calls.
    #[inline]
    pub fn current(&self) -> &T {
        match self.values.get(INDEX.get()) {
            Some(value) => &value.0,
            None => self.assign(),
        }
    }

    /// Fixes the calling thread's index, so that each scheduler thread keeps
    /// to its own value. Every `PerScheduler` has one value per scheduler, so
    /// an index wrapped to this one's length is in range for all of them.
    #[cold]
    fn assign(&self) -> &T {
        static NEXT: AtomicUsize = AtomicUsize::new(0);

        let index = NEXT.fetch_add(1, Ordering::Relaxed) % self.values.len();
        INDEX.set(index);
        &self.values[index].0
    }

    pub fn iter(&self) -> impl Iterator<Item = &T> {
        self.values.iter().map(|value| &value.0)
    }

    pub fn len(&self) -> usize {
        self.values.len()
    }

    /// The values' own size, padding included, but not anything they point to.
    pub fn memory(&self) -> usize {
        self.values.len() * size_of::<CachePadded<T>>()
    }
}
