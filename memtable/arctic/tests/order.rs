use core::ffi::{c_char, c_void};
use std::collections::BTreeMap;

use arctic_rocksdb::*;

fn keys() -> Vec<Vec<u8>> {
    let mut x: u64 = 88172645463325252;
    let mut out = Vec::new();
    for i in 0..20000 {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        let len = 1 + (x % 12) as usize;
        let mut k: Vec<u8> = (0..len).map(|j| 1 + ((x >> (j * 5)) % 250) as u8).collect();
        if i % 7 == 0 {
            k.truncate(1 + len / 2);
        }
        out.push(k);
    }
    out
}

struct Store {
    handles: Vec<Box<u64>>,
}

impl Store {
    fn handle(&mut self, id: u64) -> *const c_char {
        self.handles.push(Box::new(id));
        &**self.handles.last().unwrap() as *const u64 as *const c_char
    }
}

fn id(p: *const c_char) -> Option<u64> {
    if p.is_null() { None } else { Some(unsafe { *(p as *const u64) }) }
}

extern "C" fn collect(arg: *mut c_void, entry: *const c_char) -> bool {
    let v = unsafe { &mut *(arg as *mut Vec<u64>) };
    v.push(unsafe { *(entry as *const u64) });
    v.len() < 3
}

#[test]
fn ffi_matches_an_ordered_map() {
    let m = arctic_new();
    let mut store = Store { handles: Vec::new() };
    let mut reference = BTreeMap::new();
    for (i, k) in keys().into_iter().enumerate() {
        let fresh = !reference.contains_key(&k);
        let h = store.handle(i as u64);
        assert_eq!(unsafe { arctic_insert(m, k.as_ptr().cast(), k.len(), h) }, fresh);
        reference.entry(k).or_insert(i as u64);
    }
    assert!(unsafe { arctic_memory(m) } > 0);
    let c = unsafe { arctic_iter(m) };
    let mut all = Vec::new();
    let mut p = unsafe { arctic_iter_first(c) };
    while let Some(v) = id(p) {
        all.push(v);
        p = unsafe { arctic_iter_next(c) };
    }
    assert_eq!(all, reference.values().copied().collect::<Vec<_>>());
    let mut back = Vec::new();
    let mut p = unsafe { arctic_iter_last(c) };
    while let Some(v) = id(p) {
        back.push(v);
        p = unsafe { arctic_iter_next(c) };
    }
    all.reverse();
    assert_eq!(back, all);
    for probe in keys().iter().step_by(13).map(|k| {
        let mut q = k.clone();
        q.push(0x80);
        [k.clone(), q, k[..k.len().div_ceil(2)].to_vec()]
    }).flatten() {
        let want = reference.range(probe.clone()..).next().map(|(_, v)| *v);
        assert_eq!(id(unsafe { arctic_iter_seek(c, probe.as_ptr().cast(), probe.len()) }), want);
        let want = reference.range(..=probe.clone()).next_back().map(|(_, v)| *v);
        assert_eq!(id(unsafe { arctic_iter_seek_for_prev(c, probe.as_ptr().cast(), probe.len()) }), want);
        let mut got = Vec::new();
        unsafe { arctic_get(m, probe.as_ptr().cast(), probe.len(), &mut got as *mut Vec<u64> as *mut c_void, collect) };
        let want: Vec<u64> = reference.range(probe.clone()..).take(3).map(|(_, v)| *v).collect();
        assert_eq!(got, want);
        assert_eq!(unsafe { arctic_contains(m, probe.as_ptr().cast(), probe.len()) }, reference.contains_key(&probe));
    }
    unsafe { arctic_iter_destroy(c) };
    unsafe { arctic_destroy(m) };
}
