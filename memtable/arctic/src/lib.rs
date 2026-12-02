use core::cell::Cell;
use core::ffi::{c_char, c_void};
use std::alloc::{GlobalAlloc, Layout};
use std::any::Any;
use std::sync::atomic::{AtomicI64, Ordering};

use arctic::key::{BoxedSlice, NonNull, Slice};
use arctic::{ConcurrentMap, Order};

type Key = BoxedSlice<NonNull, [u8]>;
type Map = ConcurrentMap<Key, u64>;
type Bound = Slice<NonNull, [u8]>;

thread_local! {
    static SCOPE: Cell<*const AtomicI64> = const { Cell::new(core::ptr::null()) };
}

struct Counted;

fn charge(bytes: i64) {
    let _ = SCOPE.try_with(|s| {
        let p = s.get();
        if !p.is_null() {
            unsafe { (*p).fetch_add(bytes, Ordering::Relaxed) };
        }
    });
}

unsafe impl GlobalAlloc for Counted {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        charge(l.size() as i64);
        unsafe { mimalloc::MiMalloc.alloc(l) }
    }
    unsafe fn alloc_zeroed(&self, l: Layout) -> *mut u8 {
        charge(l.size() as i64);
        unsafe { mimalloc::MiMalloc.alloc_zeroed(l) }
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        charge(-(l.size() as i64));
        unsafe { mimalloc::MiMalloc.dealloc(p, l) }
    }
    unsafe fn realloc(&self, p: *mut u8, l: Layout, n: usize) -> *mut u8 {
        charge(n as i64 - l.size() as i64);
        unsafe { mimalloc::MiMalloc.realloc(p, l, n) }
    }
}

#[global_allocator]
static GLOBAL: Counted = Counted;

pub struct ArcticMap {
    map: Map,
    bytes: AtomicI64,
}

struct Scope(*const AtomicI64);

impl Scope {
    fn new(c: &AtomicI64) -> Self {
        Scope(SCOPE.with(|s| s.replace(c as *const AtomicI64)))
    }
}

impl Drop for Scope {
    fn drop(&mut self) {
        SCOPE.with(|s| s.set(self.0));
    }
}

unsafe fn bound<'a>(k: *const c_char, n: usize) -> &'a Bound {
    unsafe { Bound::new_unchecked(core::slice::from_raw_parts(k.cast::<u8>(), n)) }
}

unsafe fn map_ref<'a>(m: *const c_void) -> &'a ArcticMap {
    unsafe { &*m.cast::<ArcticMap>() }
}

#[unsafe(no_mangle)]
pub extern "C" fn arctic_new() -> *mut c_void {
    let m = Box::new(ArcticMap { map: Map::default(), bytes: AtomicI64::new(0) });
    let _s = Scope::new(&m.bytes);
    Box::into_raw(m).cast()
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn arctic_destroy(m: *mut c_void) {
    if !m.is_null() {
        drop(unsafe { Box::from_raw(m.cast::<ArcticMap>()) });
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn arctic_insert(m: *const c_void, k: *const c_char, n: usize, handle: *const c_char) -> bool {
    let m = unsafe { map_ref(m) };
    let _s = Scope::new(&m.bytes);
    m.map.insert(unsafe { bound(k, n) }, handle as u64).is_ok()
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn arctic_contains(m: *const c_void, k: *const c_char, n: usize) -> bool {
    let m = unsafe { map_ref(m) };
    m.map.contains_key(unsafe { bound(k, n) })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn arctic_memory(m: *const c_void) -> i64 {
    unsafe { map_ref(m) }.bytes.load(Ordering::Relaxed)
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn arctic_get(
    m: *const c_void,
    k: *const c_char,
    n: usize,
    arg: *mut c_void,
    callback: extern "C" fn(*mut c_void, *const c_char) -> bool,
) {
    let m = unsafe { map_ref(m) };
    let shard = m.map.range(unsafe { bound(k, n) }..);
    let mut it = shard.values(Order::Ascend);
    while let Some(v) = it.lend() {
        if !callback(arg, *v as *const c_char) {
            break;
        }
    }
}

pub struct Cursor {
    iter: Option<Box<dyn Iterator<Item = u64>>>,
    shard: Option<Box<dyn Any>>,
    key: Box<[u8]>,
    map: &'static ArcticMap,
}

impl Cursor {
    fn clear(&mut self) {
        self.iter = None;
        self.shard = None;
    }

    fn open<R>(&mut self, range: R, order: Order) -> *const c_char
    where
        R: arctic::Range<<Key as arctic::Key>::Read<'static>> + 'static,
    {
        let shard = Box::new(self.map.map.range(range));
        let ptr: *const _ = &*shard;
        let shard_ref = unsafe { &*ptr };
        let mut iter: Box<dyn Iterator<Item = u64>> = Box::new(shard_ref.values(order));
        let first = iter.next().unwrap_or(0);
        self.shard = Some(shard);
        self.iter = Some(iter);
        first as *const c_char
    }

    fn set_key(&mut self, k: *const c_char, n: usize) -> &'static Bound {
        self.key = unsafe { core::slice::from_raw_parts(k.cast::<u8>(), n) }.into();
        unsafe { Bound::new_unchecked(&*(&*self.key as *const [u8])) }
    }
}

impl Drop for Cursor {
    fn drop(&mut self) {
        self.clear();
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn arctic_iter(m: *const c_void) -> *mut c_void {
    let map: &'static ArcticMap = unsafe { &*m.cast::<ArcticMap>() };
    Box::into_raw(Box::new(Cursor { iter: None, shard: None, key: Box::new([]), map })).cast()
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn arctic_iter_destroy(c: *mut c_void) {
    if !c.is_null() {
        drop(unsafe { Box::from_raw(c.cast::<Cursor>()) });
    }
}

unsafe fn cursor<'a>(c: *mut c_void) -> &'a mut Cursor {
    unsafe { &mut *c.cast::<Cursor>() }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn arctic_iter_seek(c: *mut c_void, k: *const c_char, n: usize) -> *const c_char {
    let c = unsafe { cursor(c) };
    c.clear();
    let b = c.set_key(k, n);
    c.open(b.., Order::Ascend)
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn arctic_iter_seek_for_prev(c: *mut c_void, k: *const c_char, n: usize) -> *const c_char {
    let c = unsafe { cursor(c) };
    c.clear();
    let b = c.set_key(k, n);
    c.open(..=b, Order::Descend)
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn arctic_iter_first(c: *mut c_void) -> *const c_char {
    let c = unsafe { cursor(c) };
    c.clear();
    c.open(.., Order::Ascend)
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn arctic_iter_last(c: *mut c_void) -> *const c_char {
    let c = unsafe { cursor(c) };
    c.clear();
    c.open(.., Order::Descend)
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn arctic_iter_next(c: *mut c_void) -> *const c_char {
    let c = unsafe { cursor(c) };
    c.iter.as_mut().and_then(|i| i.next()).unwrap_or(0) as *const c_char
}
