//! Safe wrappers over the erl_nif calls Rustler doesn't wrap the way this
//! crate needs.

use rustler::sys::{
    enif_get_double, enif_get_list_cell, enif_get_tuple, enif_is_identical,
    enif_map_iterator_create, enif_map_iterator_destroy, enif_map_iterator_get_pair,
    enif_map_iterator_next, enif_system_info, ErlNifMapIterator, ErlNifMapIteratorEntry,
    ErlNifSysInfo, ErlNifTerm,
};
use rustler::{Env, Term};
use std::mem::size_of;

pub fn scheduler_count() -> usize {
    let mut info: ErlNifSysInfo = unsafe { std::mem::zeroed() };
    unsafe {
        enif_system_info(&mut info, size_of::<ErlNifSysInfo>());
    }
    info.scheduler_threads as usize
}

/// Whether two terms are `=:=`. The terms may belong to different
/// environments, as long as both are live.
pub fn terms_identical(a: ErlNifTerm, b: ErlNifTerm) -> bool {
    a == b || unsafe { enif_is_identical(a, b) == 1 }
}

/// A term's bits. An atom's are the same wherever the atom appears.
pub fn term_bits(term: ErlNifTerm) -> u64 {
    // SAFETY: `ErlNifTerm` is a transparent wrapper of a word.
    (unsafe { std::mem::transmute::<ErlNifTerm, usize>(term) }) as u64
}

// rustler's f64 decoder falls back to integer decoding.
// We don't want this behavior in Measurement::decode().
// 5 and 5.0 must not be stored as the same value.
pub fn term_as_f64(term: Term) -> Option<f64> {
    let mut value = 0f64;
    let found =
        unsafe { enif_get_double(term.get_env().as_c_arg(), term.as_c_arg(), &mut value) } == 1;
    found.then_some(value)
}

/// A list's head and tail. `None` both for the empty list and for a term
/// that isn't a list, which `Term::is_empty_list` tells apart.
///
/// Walking a list with this skips the `enif_is_list` that Rustler's
/// `ListIterator` starts with, and its panic at an improper tail.
#[inline]
pub fn list_cell<'a>(list: Term<'a>) -> Option<(Term<'a>, Term<'a>)> {
    let env = list.get_env();
    let mut head = ErlNifTerm::default();
    let mut tail = ErlNifTerm::default();
    let found =
        unsafe { enif_get_list_cell(env.as_c_arg(), list.as_c_arg(), &mut head, &mut tail) };

    (found == 1).then(|| unsafe { (Term::new(env, head), Term::new(env, tail)) })
}

/// Calls `f` with the index, key and value of each of a map's first `len`
/// pairs, until it returns `false`. Returns whether `f` accepted them all.
/// Identical maps yield their pairs in the same order.
///
/// `len` is at most the map's size. Knowing it saves the two calls with which
/// Rustler's `MapIterator` finds the end of the map.
pub fn map_pairs<'a>(
    map: Term<'a>,
    len: usize,
    mut f: impl FnMut(usize, Term<'a>, Term<'a>) -> bool,
) -> bool {
    let env = map.get_env();
    let mut iter: ErlNifMapIterator = unsafe { std::mem::zeroed() };
    let created = unsafe {
        enif_map_iterator_create(
            env.as_c_arg(),
            map.as_c_arg(),
            &mut iter,
            ErlNifMapIteratorEntry::ERL_NIF_MAP_ITERATOR_HEAD,
        )
    };
    if created != 1 {
        return false;
    }

    let mut index = 0;
    while index < len {
        let mut key = ErlNifTerm::default();
        let mut value = ErlNifTerm::default();
        let found =
            unsafe { enif_map_iterator_get_pair(env.as_c_arg(), &mut iter, &mut key, &mut value) };
        if found != 1 || !unsafe { f(index, Term::new(env, key), Term::new(env, value)) } {
            break;
        }

        index += 1;
        if index < len {
            unsafe { enif_map_iterator_next(env.as_c_arg(), &mut iter) };
        }
    }

    unsafe { enif_map_iterator_destroy(env.as_c_arg(), &mut iter) };
    index == len
}

/// A tuple's elements, read in place rather than collected into a `Vec` as
/// `rustler::types::tuple::get_tuple` does.
pub struct TupleElements<'a> {
    env: Env<'a>,
    elements: &'a [ErlNifTerm],
}

impl<'a> TupleElements<'a> {
    pub fn new(tuple: Term<'a>) -> Option<Self> {
        let env = tuple.get_env();
        let mut arity = 0;
        let mut first = std::ptr::null();
        let found =
            unsafe { enif_get_tuple(env.as_c_arg(), tuple.as_c_arg(), &mut arity, &mut first) };
        if found != 1 {
            return None;
        }

        // An empty tuple's pointer need not be one a slice can be made from.
        let elements = match usize::try_from(arity) {
            Ok(arity) if arity > 0 => unsafe { std::slice::from_raw_parts(first, arity) },
            _ => &[],
        };
        Some(TupleElements { env, elements })
    }

    pub fn get(&self, index: usize) -> Option<Term<'a>> {
        let element = *self.elements.get(index)?;
        Some(unsafe { Term::new(self.env, element) })
    }

    /// Every element, if there are `N` of them.
    pub fn all<const N: usize>(&self) -> Option<[Term<'a>; N]> {
        let elements: [ErlNifTerm; N] = self.elements.try_into().ok()?;
        Some(elements.map(|element| unsafe { Term::new(self.env, element) }))
    }
}
