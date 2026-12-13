//! The lock of a scheduler's shard.
//!
//! An `RwLock` takes a locked instruction to lock and another to unlock, and
//! the pair is a tenth of what storing a counter takes. `Owned` takes one, by
//! keeping its readers out of the owner's way:
//!
//! - One owner at a time holds the value, and reads it without waiting for
//!   the readers. Owners wait for each other by spinning, which is what lets
//!   one release with a plain store. An owner holds the value for the length
//!   of an insert or of a prune.
//! - Any number of readers read the value alongside the owner.
//! - The owner changes the value only once the readers have left.
//!
//! So an owner can change what the readers see only through the value's own
//! atomics, or through `Owner::with_mut`.

use parking_lot::{RwLock, RwLockReadGuard};
use std::cell::UnsafeCell;
use std::hint::spin_loop;
use std::ops::Deref;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::yield_now;

pub struct Owned<T> {
    owned: AtomicBool,
    readers: RwLock<()>,
    value: UnsafeCell<T>,
}

// SAFETY: an `Owned` hands out `&T` to several threads at once, and `&mut T`
// to one thread at a time.
unsafe impl<T: Send + Sync> Sync for Owned<T> {}

/// The spins an owner waits for another before it yields its thread.
const SPINS: u32 = 64;

impl<T> Owned<T> {
    pub fn new(value: T) -> Self {
        Owned {
            owned: AtomicBool::new(false),
            readers: RwLock::new(()),
            value: UnsafeCell::new(value),
        }
    }

    #[inline]
    pub fn own(&self) -> Owner<'_, T> {
        if self.owned.swap(true, Ordering::Acquire) {
            self.wait();
        }
        Owner { lock: self }
    }

    #[cold]
    fn wait(&self) {
        let mut spins = 0;

        while self.owned.load(Ordering::Relaxed) || self.owned.swap(true, Ordering::Acquire) {
            if spins < SPINS {
                spins += 1;
                spin_loop();
            } else {
                yield_now();
            }
        }
    }

    pub fn read(&self) -> Reader<'_, T> {
        let guard = self.readers.read();

        Reader {
            // SAFETY: the value changes only under the readers' write lock.
            value: unsafe { &*self.value.get() },
            _guard: guard,
        }
    }
}

/// Holds the value until dropped.
pub struct Owner<'a, T> {
    lock: &'a Owned<T>,
}

impl<T> Owner<'_, T> {
    /// Changes the value, once the readers have left.
    pub fn with_mut<R>(&mut self, f: impl FnOnce(&mut T) -> R) -> R {
        let _readers = self.lock.readers.write();

        // SAFETY: the readers are locked out, there is no other owner, and
        // `&mut self` ends every borrow of the value that this owner lent.
        f(unsafe { &mut *self.lock.value.get() })
    }
}

impl<T> Deref for Owner<'_, T> {
    type Target = T;

    #[inline]
    fn deref(&self) -> &T {
        // SAFETY: the value changes only through an owner, and this is the
        // only one.
        unsafe { &*self.lock.value.get() }
    }
}

impl<T> Drop for Owner<'_, T> {
    #[inline]
    fn drop(&mut self) {
        self.lock.owned.store(false, Ordering::Release);
    }
}

/// Keeps the value from changing, other than through its atomics, until
/// dropped.
pub struct Reader<'a, T> {
    value: &'a T,
    _guard: RwLockReadGuard<'a, ()>,
}

impl<T> Deref for Reader<'_, T> {
    type Target = T;

    fn deref(&self) -> &T {
        self.value
    }
}
