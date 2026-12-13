//! Integers that one thread at a time adds to while others read them.
//!
//! An insert holds its scheduler's shard to itself among inserts, so it adds
//! to a tally with a load and a store rather than an atomic add. A tally is
//! still an atomic, because a scrape reads it while an insert may be adding.

use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};

macro_rules! tally {
    ($(#[$doc:meta])* $name:ident, $atomic:ty, $int:ty) => {
        $(#[$doc])*
        pub struct $name($atomic);

        impl $name {
            pub fn new(value: $int) -> Self {
                $name(<$atomic>::new(value))
            }

            /// Lost if another thread adds at the same time: only for the
            /// insert that holds the tally's shard.
            #[inline]
            pub fn add(&self, delta: $int) {
                let value = self.0.load(Ordering::Relaxed);
                self.0.store(value.wrapping_add(delta), Ordering::Relaxed);
            }

            pub fn get(&self) -> $int {
                self.0.load(Ordering::Relaxed)
            }
        }
    };
}

tally!(
    /// A sum of the values recorded.
    Total,
    AtomicI64,
    i64
);

tally!(
    /// A number of values recorded.
    Count,
    AtomicU64,
    u64
);
