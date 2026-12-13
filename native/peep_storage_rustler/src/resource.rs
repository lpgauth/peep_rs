//! The NIF resource a storage lives in.
//!
//! Registered and read here rather than through Rustler, which finds a
//! resource's type in a hash map every time it decodes one.

use crate::Storage;
use rustler::sys::{
    c_void, enif_alloc_resource, enif_get_resource, enif_make_resource, enif_open_resource_type,
    enif_release_resource, ErlNifEnv, ErlNifResourceFlags, ErlNifResourceType,
};
use rustler::{Env, Term};
use std::mem::size_of;
use std::ptr;
use std::sync::atomic::{AtomicPtr, Ordering};

static TYPE: AtomicPtr<ErlNifResourceType> = AtomicPtr::new(ptr::null_mut());

/// A resource holds a pointer to its storage rather than the storage, read
/// and written unaligned, so that nothing depends on how ERTS aligns a
/// resource.
type Slot = *mut Storage;

/// Registers the resource type. Only for the NIF library's `load` callback.
pub fn open(env: Env) -> bool {
    let resource_type = unsafe {
        enif_open_resource_type(
            env.as_c_arg(),
            ptr::null(),
            c"storage".as_ptr(),
            Some(destructor),
            ErlNifResourceFlags::ERL_NIF_RT_CREATE,
            ptr::null_mut(),
        )
    };

    TYPE.store(resource_type.cast_mut(), Ordering::Relaxed);
    !resource_type.is_null()
}

unsafe extern "C" fn destructor(_env: *mut ErlNifEnv, resource: *mut c_void) {
    drop(Box::from_raw(resource.cast::<Slot>().read_unaligned()));
}

/// A term that owns `storage`, which is dropped once the term is collected.
pub fn make(env: Env, storage: Storage) -> Term {
    unsafe {
        let resource = enif_alloc_resource(TYPE.load(Ordering::Relaxed), size_of::<Slot>());
        resource
            .cast::<Slot>()
            .write_unaligned(Box::into_raw(Box::new(storage)));

        // The term keeps the resource alive from here on.
        let term = enif_make_resource(env.as_c_arg(), resource);
        enif_release_resource(resource);
        Term::new(env, term)
    }
}

/// The storage owned by a term from `make`. `None` for any other term.
#[inline]
pub fn get<'a>(term: Term<'a>) -> Option<&'a Storage> {
    let mut resource = ptr::null();
    let found = unsafe {
        enif_get_resource(
            term.get_env().as_c_arg(),
            term.as_c_arg(),
            TYPE.load(Ordering::Relaxed),
            &mut resource,
        )
    };

    // The term outlives 'a, and its resource the term.
    (found == 1).then(|| unsafe { &*resource.cast::<Slot>().read_unaligned() })
}
