//! `crates/syncbase-ffi` as the generated Swift and Kotlin see it: the same Rust API, but each
//! call goes through the C functions of the shared library in `SYNCBASE_FFI_LIB`. So the
//! crate's own tests, which are included at the end, run against either library.

use std::cell::Cell;
use std::collections::HashMap;
use std::fmt::Debug;
use std::os::raw::c_void;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

pub use syncbase_core::{RowKey, RowState};

#[repr(C)]
#[derive(Clone, Copy)]
pub struct Buffer {
    pub capacity: u64,
    pub len: u64,
    pub data: *mut u8,
}

#[repr(C)]
#[derive(Clone, Copy)]
pub struct ForeignBytes {
    len: i32,
    data: *const u8,
}

#[repr(C)]
pub struct Status {
    pub code: i8,
    pub error: Buffer,
}

const EMPTY: Buffer = Buffer { capacity: 0, len: 0, data: std::ptr::null_mut() };

#[repr(C)]
struct HandlerTable {
    apply: unsafe extern "C" fn(u64, Buffer, Buffer, Buffer, Buffer, Buffer, *mut Buffer, *mut Status),
    free: unsafe extern "C" fn(u64),
}

/// A loaded library.
pub struct Lib {
    lib: libloading::Library,
    symbols: Mutex<HashMap<&'static str, usize>>,
    /// 0 or 1: a process loads at most two.
    number: usize,
}

impl Lib {
    pub fn load(path: &str) -> &'static Lib {
        let lib = unsafe { libloading::Library::new(path) }.unwrap_or_else(|e| panic!("{path}: {e}"));
        let mut instances = INSTANCES.lock().unwrap();
        let number = instances.len();
        assert!(number < 2, "a third library");
        let lib: &'static Lib = Box::leak(Box::new(Lib { lib, symbols: Mutex::default(), number }));
        type Init = unsafe extern "C" fn(*const HandlerTable);
        let init: Init = unsafe { std::mem::transmute(lib.symbol("uniffi_syncbase_ffi_fn_init_callback_vtable_nativecommandhandler")) };
        let table = Box::leak(Box::new(HandlerTable {
            apply: if number == 0 { apply::<0> } else { apply::<1> },
            free: free_handler,
        }));
        instances.push(lib);
        drop(instances);
        unsafe { init(table) };
        lib
    }

    pub fn symbol(&self, name: &'static str) -> usize {
        *self.symbols.lock().unwrap().entry(name).or_insert_with(|| {
            let s: libloading::Symbol<*mut c_void> = unsafe { self.lib.get(name.as_bytes()) }.unwrap_or_else(|e| panic!("{e}"));
            unsafe { s.try_as_raw_ptr() }.unwrap() as usize
        })
    }

    /// A buffer with `bytes`: made from them as Swift does, or first made and then filled, with
    /// room to spare, as Kotlin does.
    pub fn buffer(&self, bytes: &[u8]) -> Buffer {
        static KOTLIN: AtomicBool = AtomicBool::new(false);
        let mut st = Status { code: 0, error: EMPTY };
        let mut b = if KOTLIN.fetch_xor(true, Ordering::Relaxed) {
            type F = unsafe extern "C" fn(u64, *mut Status) -> Buffer;
            let f: F = unsafe { std::mem::transmute(cached!(self, "ffi_syncbase_ffi_rustbuffer_alloc")) };
            let size = bytes.len() as u64 + bytes.len() as u64 % 3;
            let b = unsafe { f(size, &mut st) };
            assert!(!b.data.is_null() && b.len == size);
            let room = unsafe { std::slice::from_raw_parts_mut(b.data, b.len as usize) };
            room[..bytes.len()].copy_from_slice(bytes);
            b
        } else {
            type F = unsafe extern "C" fn(ForeignBytes, *mut Status) -> Buffer;
            let f: F = unsafe { std::mem::transmute(cached!(self, "ffi_syncbase_ffi_rustbuffer_from_bytes")) };
            let b = unsafe { f(ForeignBytes { len: bytes.len() as i32, data: bytes.as_ptr() }, &mut st) };
            assert_eq!(b.len, bytes.len() as u64);
            b
        };
        assert_eq!(st.code, 0);
        assert!(b.capacity >= b.len);
        b.len = bytes.len() as u64;
        b
    }

    /// Copy a buffer and free it, as the hosts do.
    pub fn take(&self, b: Buffer) -> Vec<u8> {
        let out = if b.len == 0 { Vec::new() } else { unsafe { std::slice::from_raw_parts(b.data, b.len as usize) }.to_vec() };
        type F = unsafe extern "C" fn(Buffer, *mut Status);
        let f: F = unsafe { std::mem::transmute(cached!(self, "ffi_syncbase_ffi_rustbuffer_free")) };
        let mut st = Status { code: 0, error: EMPTY };
        unsafe { f(b, &mut st) };
        out
    }

    fn check(&self, st: Status) -> Outcome<()> {
        match st.code {
            0 => Ok(()),
            1 => {
                let e = self.take(st.error);
                let text = || String::from_utf8(e[8..8 + be32(&e[4..]) as usize].to_vec()).unwrap();
                Err(Broken::Error(match be32(&e) {
                    1 => FfiError::Engine { msg: text() },
                    2 => FfiError::InvalidJson { msg: text() },
                    3 => FfiError::Yrs { msg: text() },
                    4 => FfiError::Stale,
                    5 => FfiError::Poisoned,
                    n => panic!("no FfiError has number {n}"),
                }))
            }
            2 => Err(Broken::Panic(String::from_utf8(self.take(st.error)).unwrap())),
            n => panic!("status {n}"),
        }
    }
}

/// The address of a symbol of `$lib`, looked up once per place and library, so that a benchmark
/// of two libraries does not charge the second for looking up.
macro_rules! cached {
    ($lib:expr, $name:literal) => {{
        static AT: [OnceLock<usize>; 2] = [const { OnceLock::new() }; 2];
        let lib: &Lib = $lib;
        *AT[lib.number].get_or_init(|| lib.symbol($name))
    }};
}
use cached;

static INSTANCES: Mutex<Vec<&'static Lib>> = Mutex::new(Vec::new());
thread_local! { static CURRENT: Cell<Option<&'static Lib>> = const { Cell::new(None) }; }

/// The library that this thread makes objects with.
pub fn lib() -> &'static Lib {
    static DEFAULT: OnceLock<&'static Lib> = OnceLock::new();
    CURRENT.get().unwrap_or_else(|| DEFAULT.get_or_init(|| Lib::load(&std::env::var("SYNCBASE_FFI_LIB").expect("set SYNCBASE_FFI_LIB to a shared library"))))
}

/// Run `f` with `l` in place of the default library.
pub fn with_lib<T>(l: &'static Lib, f: impl FnOnce() -> T) -> T {
    let before = CURRENT.replace(Some(l));
    let out = f();
    CURRENT.set(before);
    out
}

#[derive(Debug, Clone, PartialEq)]
pub enum FfiError {
    Engine { msg: String },
    InvalidJson { msg: String },
    Yrs { msg: String },
    Stale,
    Poisoned,
}

impl std::fmt::Display for FfiError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            FfiError::Engine { msg } => write!(f, "engine error: {msg}"),
            FfiError::InvalidJson { msg } => write!(f, "invalid JSON: {msg}"),
            FfiError::Yrs { msg } => write!(f, "yrs error: {msg}"),
            FfiError::Stale => write!(f, "the rows were fetched before others were taken away: fetch them again"),
            FfiError::Poisoned => write!(f, "engine lock poisoned"),
        }
    }
}

/// Why a call failed; the hosts throw an internal error for a panic.
#[derive(Debug, Clone, PartialEq)]
pub enum Broken {
    Error(FfiError),
    Panic(String),
}

pub type Outcome<T> = Result<T, Broken>;
type FfiResult<T> = Result<T, FfiError>;

fn be32(b: &[u8]) -> u32 {
    u32::from_be_bytes(b[..4].try_into().unwrap())
}

/// A panic of the library is one here.
fn known<T>(r: Outcome<T>) -> FfiResult<T> {
    r.map_err(|e| match e {
        Broken::Error(e) => e,
        Broken::Panic(m) => panic!("the library panicked: {m}"),
    })
}

/// A type that crosses the interface.
pub trait Crosses: Sized {
    type C: Copy;
    fn lower(self, l: &Lib) -> Self::C;
    fn lift(l: &Lib, c: Self::C) -> Self;
}

macro_rules! plain {
    ($($t:ty => $c:ty),*) => { $(impl Crosses for $t {
        type C = $c;
        fn lower(self, _: &Lib) -> $c { self as $c }
        fn lift(_: &Lib, c: $c) -> Self { c as $t }
    })* };
}
plain!(u64 => u64, u32 => u32, i8 => i8);

impl Crosses for () {
    type C = ();
    fn lower(self, _: &Lib) {}
    fn lift(_: &Lib, _: ()) {}
}
impl Crosses for bool {
    type C = i8;
    fn lower(self, _: &Lib) -> i8 { self as i8 }
    fn lift(_: &Lib, c: i8) -> bool {
        assert!(c == 0 || c == 1);
        c == 1
    }
}
impl Crosses for String {
    type C = Buffer;
    fn lower(self, l: &Lib) -> Buffer { l.buffer(self.as_bytes()) }
    fn lift(l: &Lib, c: Buffer) -> String { String::from_utf8(l.take(c)).unwrap() }
}

/// What goes inside a buffer.
trait Packs: Sized {
    fn pack(self, out: &mut Vec<u8>);
    fn unpack(b: &mut &[u8]) -> Self;
}
fn cut<'a>(b: &mut &'a [u8], n: usize) -> &'a [u8] {
    let (a, rest) = b.split_at(n);
    *b = rest;
    a
}
impl Packs for u32 {
    fn pack(self, out: &mut Vec<u8>) { out.extend(self.to_be_bytes()) }
    fn unpack(b: &mut &[u8]) -> Self { be32(cut(b, 4)) }
}
impl Packs for u64 {
    fn pack(self, out: &mut Vec<u8>) { out.extend(self.to_be_bytes()) }
    fn unpack(b: &mut &[u8]) -> Self { u64::from_be_bytes(cut(b, 8).try_into().unwrap()) }
}
struct Bytes(Vec<u8>);
impl Packs for Bytes {
    fn pack(self, out: &mut Vec<u8>) {
        (self.0.len() as u32).pack(out);
        out.extend(self.0);
    }
    fn unpack(b: &mut &[u8]) -> Self {
        let n = u32::unpack(b);
        Bytes(cut(b, n as usize).to_vec())
    }
}
impl Packs for String {
    fn pack(self, out: &mut Vec<u8>) { Bytes(self.into_bytes()).pack(out) }
    fn unpack(b: &mut &[u8]) -> Self { String::from_utf8(Bytes::unpack(b).0).unwrap() }
}
impl Packs for Vec<u8> {
    fn pack(self, out: &mut Vec<u8>) { Bytes(self).pack(out) }
    fn unpack(b: &mut &[u8]) -> Self { Bytes::unpack(b).0 }
}

/// One list of a partial model; a record, so it crosses as its fields in a buffer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplicaSlice {
    pub model: String,
    pub index: String,
    pub key: String,
}
impl Packs for ReplicaSlice {
    fn pack(self, out: &mut Vec<u8>) { for s in [self.model, self.index, self.key] { s.pack(out) } }
    fn unpack(b: &mut &[u8]) -> Self { ReplicaSlice { model: String::unpack(b), index: String::unpack(b), key: String::unpack(b) } }
}
impl Crosses for ReplicaSlice {
    type C = Buffer;
    fn lower(self, l: &Lib) -> Buffer { lower_with(l, |out| self.pack(out)) }
    fn lift(l: &Lib, c: Buffer) -> Self { lift_with(l, c, ReplicaSlice::unpack) }
}

fn lower_with(l: &Lib, f: impl FnOnce(&mut Vec<u8>)) -> Buffer {
    let mut out = Vec::new();
    f(&mut out);
    l.buffer(&out)
}
fn lift_with<T>(l: &Lib, c: Buffer, f: impl FnOnce(&mut &[u8]) -> T) -> T {
    let data = l.take(c);
    let mut b = &data[..];
    let out = f(&mut b);
    assert!(b.is_empty(), "{} bytes too many", b.len());
    out
}

impl<T: Packs> Crosses for Option<T> {
    type C = Buffer;
    fn lower(self, l: &Lib) -> Buffer {
        lower_with(l, |out| {
            out.push(self.is_some() as u8);
            if let Some(v) = self { v.pack(out) }
        })
    }
    fn lift(l: &Lib, c: Buffer) -> Self { lift_with(l, c, |b| (cut(b, 1)[0] == 1).then(|| T::unpack(b))) }
}
/// Lists; `Vec<u8>` is packed as bytes.
macro_rules! lists {
    ($($t:ty),*) => { $(impl Crosses for Vec<$t> {
        type C = Buffer;
        fn lower(self, l: &Lib) -> Buffer {
            lower_with(l, |out| {
                (self.len() as u32).pack(out);
                for v in self { v.pack(out) }
            })
        }
        fn lift(l: &Lib, c: Buffer) -> Self { lift_with(l, c, |b| (0..u32::unpack(b)).map(|_| <$t>::unpack(b)).collect()) }
    })* };
}
lists!(String, u32, Vec<u8>, ReplicaSlice);
impl Crosses for Vec<u8> {
    type C = Buffer;
    fn lower(self, l: &Lib) -> Buffer { lower_with(l, |out| self.pack(out)) }
    fn lift(l: &Lib, c: Buffer) -> Self { lift_with(l, c, <Vec<u8>>::unpack) }
}

/// Call `$name` of `$lib`.
macro_rules! call {
    ($lib:expr, $name:literal $(, this $this:expr)? ; $($arg:expr => $t:ty),* ; $r:ty) => {{
        let l: &'static Lib = $lib;
        type F = unsafe extern "C" fn($(call!(@ptr $this),)? $(<$t as Crosses>::C,)* *mut Status) -> <$r as Crosses>::C;
        let f: F = unsafe { std::mem::transmute(cached!(l, $name)) };
        let mut st = Status { code: 0, error: EMPTY };
        let c = unsafe { f($($this,)? $(<$t as Crosses>::lower($arg, l),)* &mut st) };
        l.check(st).map(|_| <$r as Crosses>::lift(l, c))
    }};
    (@ptr $t:expr) => { u64 };
}

/// What no host sends: an empty buffer where an optional text belongs, which breaks off a call
/// that has the object locked.
impl SyncbaseNativeEngine {
    pub fn try_query_with_broken_filter(&self, spec_json: String) -> Outcome<String> {
        call!(self.lib, "uniffi_syncbase_ffi_fn_method_syncbasenativeengine_query_json", this self.this(); spec_json => String, String::new() => String; String)
    }
}
impl YrsDocument {
    pub fn try_insert_with_broken_marks(&self) -> Outcome<Vec<u8>> {
        call!(self.lib, "uniffi_syncbase_ffi_fn_method_yrsdocument_xml_text_insert", this self.this(); "f".to_string() => String, vec![0u32] => Vec<u32>, 0 => u32, "x".to_string() => String, String::new() => String; Vec<u8>)
    }
}

macro_rules! functions {
    ($($name:ident($($a:ident: $t:ty),*) -> $r:ty = $sym:literal;)*) => { $(pub fn $name($($a: $t),*) -> FfiResult<$r> { known(call!(lib(), $sym; $($a => $t),*; $r)) })* };
}
functions! {
    client_mutations_from_engine(pending_json: String) -> String = "uniffi_syncbase_ffi_fn_func_client_mutations_from_engine";
    client_query_result_from_engine(result_json: String, model: String) -> String = "uniffi_syncbase_ffi_fn_func_client_query_result_from_engine";
    client_rows_from_engine(rows_json: String) -> String = "uniffi_syncbase_ffi_fn_func_client_rows_from_engine";
    decode_wire_json(bytes: Vec<u8>) -> String = "uniffi_syncbase_ffi_fn_func_decode_wire_json";
    encode_wire_json(json: String) -> Vec<u8> = "uniffi_syncbase_ffi_fn_func_encode_wire_json";
    engine_batch_from_server(batch_json: String, head_seq: u64) -> Option<String> = "uniffi_syncbase_ffi_fn_func_engine_batch_from_server";
    engine_op_from_client(op_json: String) -> String = "uniffi_syncbase_ffi_fn_func_engine_op_from_client";
    engine_query_spec_from_client(spec_json: String) -> String = "uniffi_syncbase_ffi_fn_func_engine_query_spec_from_client";
    engine_rows_from_server(rows_json: String) -> String = "uniffi_syncbase_ffi_fn_func_engine_rows_from_server";
    eval_declarative_command(cmd_ir_json: String, current_row_json: Option<String>, payload_json: String) -> String = "uniffi_syncbase_ffi_fn_func_eval_declarative_command";
    eval_sync_groups(templates_json: String, row_json: String) -> String = "uniffi_syncbase_ffi_fn_func_eval_sync_groups";
    merge_builtin_crdt(codec_name: String, updates: Vec<Vec<u8>>) -> Vec<u8> = "uniffi_syncbase_ffi_fn_func_merge_builtin_crdt";
    merge_yrs_updates(updates: Vec<Vec<u8>>) -> Vec<u8> = "uniffi_syncbase_ffi_fn_func_merge_yrs_updates";
    schema_json_from_lockfile(lockfile_json: String) -> String = "uniffi_syncbase_ffi_fn_func_schema_json_from_lockfile";
}
pub fn subscription_hash(model: String, index_name: String, key_value: String) -> u32 {
    known(call!(lib(), "uniffi_syncbase_ffi_fn_func_subscription_hash"; model => String, index_name => String, key_value => String; u32)).unwrap()
}

/// The host's side of an object: every call hands over a clone of the pointer.
macro_rules! object {
    ($name:ident, $clone:literal, $free:literal) => {
        impl $name {
            fn this(&self) -> u64 {
                let p = known(call!(self.lib, $clone, this self.at; ; u64)).unwrap();
                self.calls.fetch_add(1, Ordering::SeqCst);
                p
            }
            /// How many calls have had a reference of their own so far.
            pub fn calls(&self) -> u64 { self.calls.load(Ordering::SeqCst) }
            /// Free the host's reference now, though calls may be under way; none may follow.
            pub fn let_go(&self) { if !self.gone.swap(true, Ordering::SeqCst) { known(call!(self.lib, $free, this self.at; ; ())).unwrap() } }
        }
        impl Drop for $name {
            fn drop(&mut self) { self.let_go() }
        }
    };
}
/// Methods: `name` as in Rust, and `try_name`, which tells a panic from an error.
macro_rules! methods {
    ($($name:ident / $all:ident($($a:ident: $t:ty),*) -> $r:ty = $sym:literal;)*) => { $(
        #[allow(clippy::too_many_arguments)]
        pub fn $all(&self $(, $a: $t)*) -> Outcome<$r> { call!(self.lib, $sym, this self.this(); $($a => $t),*; $r) }
        #[allow(clippy::too_many_arguments)]
        pub fn $name(&self $(, $a: $t)*) -> FfiResult<$r> { known(self.$all($($a),*)) }
    )* };
}
macro_rules! sure_methods {
    ($($name:ident($($a:ident: $t:ty),*) -> $r:ty = $sym:literal;)*) => { $(
        pub fn $name(&self $(, $a: $t)*) -> $r { known(call!(self.lib, $sym, this self.this(); $($a => $t),*; $r)).unwrap() }
    )* };
}

pub struct SyncbaseNativeEngine {
    lib: &'static Lib,
    at: u64,
    gone: AtomicBool,
    calls: AtomicU64,
}
object!(SyncbaseNativeEngine, "uniffi_syncbase_ffi_fn_clone_syncbasenativeengine", "uniffi_syncbase_ffi_fn_free_syncbasenativeengine");

impl SyncbaseNativeEngine {
    pub fn open(schema_json: String, storage_dir: Option<String>) -> FfiResult<Arc<Self>> {
        let at = known(call!(lib(), "uniffi_syncbase_ffi_fn_constructor_syncbasenativeengine_open"; schema_json => String, storage_dir => Option<String>; u64))?;
        Ok(Arc::new(Self { lib: lib(), at, gone: AtomicBool::new(false), calls: AtomicU64::new(0) }))
    }
    pub fn open_with_commands(schema_json: String, storage_dir: Option<String>, commands_json: Option<String>, handled: Vec<String>, handler: Option<Arc<dyn NativeCommandHandler>>) -> FfiResult<Arc<Self>> {
        let handle = handler.map(keep_handler);
        let at = known(call!(lib(), "uniffi_syncbase_ffi_fn_constructor_syncbasenativeengine_open_with_commands";
            schema_json => String, storage_dir => Option<String>, commands_json => Option<String>, handled => Vec<String>, handle => Option<u64>; u64))?;
        Ok(Arc::new(Self { lib: lib(), at, gone: AtomicBool::new(false), calls: AtomicU64::new(0) }))
    }
    sure_methods! {
        head_seq() -> u64 = "uniffi_syncbase_ffi_fn_method_syncbasenativeengine_head_seq";
        schema_version() -> u32 = "uniffi_syncbase_ffi_fn_method_syncbasenativeengine_schema_version";
    }
    methods! {
        aggregate_in_overlay_json / try_aggregate_in_overlay_json(overlay: String, spec_json: String, filter_json: Option<String>) -> String = "uniffi_syncbase_ffi_fn_method_syncbasenativeengine_aggregate_in_overlay_json";
        aggregate_json / try_aggregate_json(spec_json: String, filter_json: Option<String>) -> String = "uniffi_syncbase_ffi_fn_method_syncbasenativeengine_aggregate_json";
        apply_local / try_apply_local(client_event_id: String, op_json: String) -> String = "uniffi_syncbase_ffi_fn_method_syncbasenativeengine_apply_local";
        apply_local_to_overlay / try_apply_local_to_overlay(name: String, client_event_id: String, op_json: String) -> String = "uniffi_syncbase_ffi_fn_method_syncbasenativeengine_apply_local_to_overlay";
        apply_server_batch / try_apply_server_batch(batch_json: String) -> String = "uniffi_syncbase_ffi_fn_method_syncbasenativeengine_apply_server_batch";
        compact_all / try_compact_all(tombstone_watermark: u64) -> Option<String> = "uniffi_syncbase_ffi_fn_method_syncbasenativeengine_compact_all";
        count_query_in_overlay_json / try_count_query_in_overlay_json(overlay: String, spec_json: String, filter_json: Option<String>) -> u64 = "uniffi_syncbase_ffi_fn_method_syncbasenativeengine_count_query_in_overlay_json";
        count_query_json / try_count_query_json(spec_json: String, filter_json: Option<String>) -> u64 = "uniffi_syncbase_ffi_fn_method_syncbasenativeengine_count_query_json";
        create_overlay / try_create_overlay(name: String, from_optimistic: bool) -> () = "uniffi_syncbase_ffi_fn_method_syncbasenativeengine_create_overlay";
        discard_overlay / try_discard_overlay(name: String) -> bool = "uniffi_syncbase_ffi_fn_method_syncbasenativeengine_discard_overlay";
        evict_rows / try_evict_rows(keys_json: String) -> String = "uniffi_syncbase_ffi_fn_method_syncbasenativeengine_evict_rows";
        explain_in_overlay_json / try_explain_in_overlay_json(overlay: String, spec_json: String, filter_json: Option<String>, analyze: bool) -> String = "uniffi_syncbase_ffi_fn_method_syncbasenativeengine_explain_in_overlay_json";
        explain_json / try_explain_json(spec_json: String, filter_json: Option<String>, analyze: bool) -> String = "uniffi_syncbase_ffi_fn_method_syncbasenativeengine_explain_json";
        flush_l0 / try_flush_l0() -> Option<String> = "uniffi_syncbase_ffi_fn_method_syncbasenativeengine_flush_l0";
        get / try_get(model: String, id: String) -> Option<String> = "uniffi_syncbase_ffi_fn_method_syncbasenativeengine_get";
        hydrate_rows / try_hydrate_rows(rows_json: String, head_seq: Option<u64>) -> String = "uniffi_syncbase_ffi_fn_method_syncbasenativeengine_hydrate_rows";
        list_overlays / try_list_overlays() -> Vec<String> = "uniffi_syncbase_ffi_fn_method_syncbasenativeengine_list_overlays";
        pending_mutations_json / try_pending_mutations_json() -> String = "uniffi_syncbase_ffi_fn_method_syncbasenativeengine_pending_mutations_json";
        promote_overlay / try_promote_overlay(name: String) -> String = "uniffi_syncbase_ffi_fn_method_syncbasenativeengine_promote_overlay";
        purge_unauthorized_rows / try_purge_unauthorized_rows(allowed_groups: Vec<String>) -> String = "uniffi_syncbase_ffi_fn_method_syncbasenativeengine_purge_unauthorized_rows";
        query_in_overlay_json / try_query_in_overlay_json(overlay: String, spec_json: String, filter_json: Option<String>) -> String = "uniffi_syncbase_ffi_fn_method_syncbasenativeengine_query_in_overlay_json";
        query_json / try_query_json(spec_json: String, filter_json: Option<String>) -> String = "uniffi_syncbase_ffi_fn_method_syncbasenativeengine_query_json";
        scan_index / try_scan_index(model: String, index_name: String, key_value: String) -> String = "uniffi_syncbase_ffi_fn_method_syncbasenativeengine_scan_index";
        scan_index_range / try_scan_index_range(model: String, index_name: String, min_key: Option<String>, max_key: Option<String>, inclusive_min: bool, inclusive_max: bool, limit: Option<u32>, descending: bool) -> String = "uniffi_syncbase_ffi_fn_method_syncbasenativeengine_scan_index_range";
        scan_model / try_scan_model(model: String) -> String = "uniffi_syncbase_ffi_fn_method_syncbasenativeengine_scan_model";
        search_full_text / try_search_full_text(model: String, field_name: String, query: String, limit: Option<u32>) -> String = "uniffi_syncbase_ffi_fn_method_syncbasenativeengine_search_full_text";
        set_schema_version / try_set_schema_version(version: u32) -> () = "uniffi_syncbase_ffi_fn_method_syncbasenativeengine_set_schema_version";
        confirm_groups / try_confirm_groups(groups: Vec<String>) -> String = "uniffi_syncbase_ffi_fn_method_syncbasenativeengine_confirm_groups";
        clear / try_clear() -> () = "uniffi_syncbase_ffi_fn_method_syncbasenativeengine_clear";
        covers_groups / try_covers_groups(given: Vec<String>) -> bool = "uniffi_syncbase_ffi_fn_method_syncbasenativeengine_covers_groups";
        instant_models / try_instant_models() -> Vec<String> = "uniffi_syncbase_ffi_fn_method_syncbasenativeengine_instant_models";
        load_snapshot / try_load_snapshot(rows_json: String, head_seq: u64, partitions_json: String, groups: Vec<String>) -> () = "uniffi_syncbase_ffi_fn_method_syncbasenativeengine_load_snapshot";
        read_token / try_read_token() -> u64 = "uniffi_syncbase_ffi_fn_method_syncbasenativeengine_read_token";
        held_slices / try_held_slices() -> Vec<ReplicaSlice> = "uniffi_syncbase_ffi_fn_method_syncbasenativeengine_held_slices";
        hydrate_slice / try_hydrate_slice(slice: Option<ReplicaSlice>, rows_json: String, token: u64) -> String = "uniffi_syncbase_ffi_fn_method_syncbasenativeengine_hydrate_slice";
        is_complete / try_is_complete() -> bool = "uniffi_syncbase_ffi_fn_method_syncbasenativeengine_is_complete";
        next_writes / try_next_writes(after: u64) -> String = "uniffi_syncbase_ffi_fn_method_syncbasenativeengine_next_writes";
        note / try_note() -> String = "uniffi_syncbase_ffi_fn_method_syncbasenativeengine_note";
        set_note / try_set_note(note: String) -> () = "uniffi_syncbase_ffi_fn_method_syncbasenativeengine_set_note";
        partition_seqs / try_partition_seqs() -> String = "uniffi_syncbase_ffi_fn_method_syncbasenativeengine_partition_seqs";
        pending_count / try_pending_count() -> u64 = "uniffi_syncbase_ffi_fn_method_syncbasenativeengine_pending_count";
        take_dropped_writes / try_take_dropped_writes() -> String = "uniffi_syncbase_ffi_fn_method_syncbasenativeengine_take_dropped_writes";
        take_id_clashes / try_take_id_clashes() -> String = "uniffi_syncbase_ffi_fn_method_syncbasenativeengine_take_id_clashes";
    }

    pub fn try_begin_load(&self) -> Outcome<Arc<Self>> {
        let at = call!(self.lib, "uniffi_syncbase_ffi_fn_method_syncbasenativeengine_begin_load", this self.this(); ; u64)?;
        Ok(Arc::new(Self { lib: self.lib, at, gone: AtomicBool::new(false), calls: AtomicU64::new(0) }))
    }
    pub fn begin_load(&self) -> FfiResult<Arc<Self>> { known(self.try_begin_load()) }
    pub fn try_finish_load(&self, load: Arc<Self>) -> Outcome<()> {
        call!(self.lib, "uniffi_syncbase_ffi_fn_method_syncbasenativeengine_finish_load", this self.this(); load.this() => u64; ())
    }
    pub fn finish_load(&self, load: Arc<Self>) -> FfiResult<()> { known(self.try_finish_load(load)) }
    /// A whole load: a bootstrap, and `lists` without rows.
    pub fn try_replace(&self, rows_json: String, head_seq: u64, partitions_json: String, groups: Vec<String>, lists: Vec<ReplicaSlice>) -> Outcome<()> {
        let load = self.try_begin_load()?;
        load.try_load_snapshot(rows_json, head_seq, partitions_json, groups)?;
        for list in lists { load.try_hydrate_slice(Some(list), "[]".into(), load.try_read_token()?)?; }
        self.try_finish_load(load)
    }

    /// The included tests look inside the engine, for which the interface has no calls.
    #[cfg(test)]
    fn lock(&self) -> FfiResult<Inside<'_>> { Ok(Inside(self)) }
}

#[cfg(test)]
use syncbase_core::{MutationOp, ServerBatch};
#[cfg(test)]
const ROWS_KEPT: usize = 1_000;

#[cfg(test)]
struct Inside<'a>(&'a SyncbaseNativeEngine);
#[cfg(test)]
impl<'a> Inside<'a> {
    fn overlay_view(&self, name: &str) -> FfiResult<View<'a>> { Ok(View::Overlay(self.0, name.to_string())) }
    fn view(&self) -> View<'a> { View::Main(self.0) }
    fn clear(&self) -> FfiResult<()> { self.0.clear() }
    fn apply_server_batch(&self, batch: &ServerBatch) -> FfiResult<String> { self.0.apply_server_batch(serde_json::to_string(batch).unwrap()) }
}

#[cfg(test)]
enum View<'a> {
    Overlay(&'a SyncbaseNativeEngine, String),
    Main(&'a SyncbaseNativeEngine),
}

#[cfg(test)]
impl View<'_> {
    fn scan_model(&self, model: &str, _: Option<()>) -> FfiResult<Vec<(RowKey, RowState)>> {
        match self {
            View::Overlay(e, name) => {
                let all = serde_json::json!({ "model": model }).to_string();
                let found: serde_json::Value = serde_json::from_str(&e.query_in_overlay_json(name.clone(), all, None)?).unwrap();
                Ok(found["hits"].as_array().unwrap().iter().map(|h| (RowKey::new(model, h["id"].as_str().unwrap()), serde_json::from_value(h["row"].clone()).unwrap())).collect())
            }
            View::Main(e) => Ok(serde_json::from_str(&e.scan_model(model.into())?).unwrap()),
        }
    }
}

pub struct YrsDocument {
    lib: &'static Lib,
    at: u64,
    gone: AtomicBool,
    calls: AtomicU64,
}
object!(YrsDocument, "uniffi_syncbase_ffi_fn_clone_yrsdocument", "uniffi_syncbase_ffi_fn_free_yrsdocument");

impl YrsDocument {
    #[allow(clippy::new_without_default)]
    pub fn new() -> Arc<Self> {
        let at = known(call!(lib(), "uniffi_syncbase_ffi_fn_constructor_yrsdocument_new"; ; u64)).unwrap();
        Arc::new(Self { lib: lib(), at, gone: AtomicBool::new(false), calls: AtomicU64::new(0) })
    }
    pub fn from_update(update: Vec<u8>) -> FfiResult<Arc<Self>> {
        let at = known(call!(lib(), "uniffi_syncbase_ffi_fn_constructor_yrsdocument_from_update"; update => Vec<u8>; u64))?;
        Ok(Arc::new(Self { lib: lib(), at, gone: AtomicBool::new(false), calls: AtomicU64::new(0) }))
    }
    sure_methods! {
        client_id() -> u64 = "uniffi_syncbase_ffi_fn_method_yrsdocument_client_id";
        delete_text(field: String, index: u32, len: u32) -> Vec<u8> = "uniffi_syncbase_ffi_fn_method_yrsdocument_delete_text";
        encode_state_as_update() -> Vec<u8> = "uniffi_syncbase_ffi_fn_method_yrsdocument_encode_state_as_update";
        encode_state_vector() -> Vec<u8> = "uniffi_syncbase_ffi_fn_method_yrsdocument_encode_state_vector";
        get_text(field: String) -> String = "uniffi_syncbase_ffi_fn_method_yrsdocument_get_text";
        get_xml_fragment_plain_text(field: String) -> String = "uniffi_syncbase_ffi_fn_method_yrsdocument_get_xml_fragment_plain_text";
        insert_text(field: String, index: u32, chunk: String) -> Vec<u8> = "uniffi_syncbase_ffi_fn_method_yrsdocument_insert_text";
        set_text(field: String, value: String) -> Vec<u8> = "uniffi_syncbase_ffi_fn_method_yrsdocument_set_text";
    }
    methods! {
        apply_update / try_apply_update(update: Vec<u8>) -> () = "uniffi_syncbase_ffi_fn_method_yrsdocument_apply_update";
        encode_diff / try_encode_diff(remote_state_vector: Vec<u8>) -> Vec<u8> = "uniffi_syncbase_ffi_fn_method_yrsdocument_encode_diff";
        get_xml_fragment_json / try_get_xml_fragment_json(field: String) -> String = "uniffi_syncbase_ffi_fn_method_yrsdocument_get_xml_fragment_json";
        xml_delete_children / try_xml_delete_children(field: String, parent_path: Vec<u32>, index: u32, len: u32) -> Vec<u8> = "uniffi_syncbase_ffi_fn_method_yrsdocument_xml_delete_children";
        xml_insert_nodes_json / try_xml_insert_nodes_json(field: String, parent_path: Vec<u32>, index: u32, nodes_json: String) -> Vec<u8> = "uniffi_syncbase_ffi_fn_method_yrsdocument_xml_insert_nodes_json";
        xml_relative_position_json / try_xml_relative_position_json(field: String, path: Vec<u32>, index: u32, assoc: i8) -> Option<String> = "uniffi_syncbase_ffi_fn_method_yrsdocument_xml_relative_position_json";
        xml_replace_fragment_json / try_xml_replace_fragment_json(field: String, nodes_json: String) -> Vec<u8> = "uniffi_syncbase_ffi_fn_method_yrsdocument_xml_replace_fragment_json";
        xml_resolve_relative_position_json / try_xml_resolve_relative_position_json(field: String, rel_pos_json: String) -> Option<String> = "uniffi_syncbase_ffi_fn_method_yrsdocument_xml_resolve_relative_position_json";
        xml_set_element_attr / try_xml_set_element_attr(field: String, path: Vec<u32>, key: String, value_json: String) -> Vec<u8> = "uniffi_syncbase_ffi_fn_method_yrsdocument_xml_set_element_attr";
        xml_text_delete / try_xml_text_delete(field: String, path: Vec<u32>, index: u32, len: u32) -> Vec<u8> = "uniffi_syncbase_ffi_fn_method_yrsdocument_xml_text_delete";
        xml_text_format / try_xml_text_format(field: String, path: Vec<u32>, index: u32, len: u32, marks_json: String) -> Vec<u8> = "uniffi_syncbase_ffi_fn_method_yrsdocument_xml_text_format";
        xml_text_insert / try_xml_text_insert(field: String, path: Vec<u32>, index: u32, chunk: String, marks_json: Option<String>) -> Vec<u8> = "uniffi_syncbase_ffi_fn_method_yrsdocument_xml_text_insert";
    }
}

pub trait NativeCommandHandler: Send + Sync {
    fn apply(&self, name: String, model: String, id: String, current_json: Option<String>, payload_json: String) -> String;
}

static HANDLERS: Mutex<Option<HashMap<u64, Arc<dyn NativeCommandHandler>>>> = Mutex::new(None);
static NEXT_HANDLER: AtomicU64 = AtomicU64::new(1);

fn keep_handler(h: Arc<dyn NativeCommandHandler>) -> u64 {
    let id = NEXT_HANDLER.fetch_add(1, Ordering::Relaxed);
    HANDLERS.lock().unwrap().get_or_insert_with(HashMap::new).insert(id, h);
    id
}

/// How many handlers the libraries still hold.
pub fn handlers_held() -> usize { HANDLERS.lock().unwrap().as_ref().map_or(0, HashMap::len) }

unsafe extern "C" fn free_handler(handle: u64) {
    let gone = HANDLERS.lock().unwrap().as_mut().unwrap().remove(&handle);
    assert!(gone.is_some(), "a handler was freed twice");
}

/// `LIB` is the place of the calling library in `INSTANCES`.
unsafe extern "C" fn apply<const LIB: usize>(handle: u64, name: Buffer, model: Buffer, id: Buffer, current: Buffer, payload: Buffer, out: *mut Buffer, status: *mut Status) {
    let l = INSTANCES.lock().unwrap()[LIB];
    let args = (String::lift(l, name), String::lift(l, model), String::lift(l, id), <Option<String>>::lift(l, current), String::lift(l, payload));
    let h = HANDLERS.lock().unwrap().as_ref().unwrap()[&handle].clone();
    match catch_unwind(AssertUnwindSafe(|| h.apply(args.0, args.1, args.2, args.3, args.4))) {
        Ok(s) => unsafe { *out = s.lower(l) },
        Err(e) => {
            let text = e.downcast_ref::<String>().cloned().or_else(|| e.downcast_ref::<&str>().map(|s| s.to_string())).unwrap_or_default();
            unsafe { *status = Status { code: 2, error: text.lower(l) } };
        }
    }
}

/// The row id, a UUID as new writes must have, that a name of up to 16 bytes stands for in the
/// tests. Ids sort as their names do.
pub fn rid(name: &str) -> String {
    let mut hex: String = name.bytes().map(|b| format!("{b:02x}")).collect();
    assert!(hex.len() <= 32, "{name}");
    hex.extend(std::iter::repeat_n('0', 32 - hex.len()));
    format!("{}-{}-{}-{}-{}", &hex[..8], &hex[8..12], &hex[12..16], &hex[16..20], &hex[20..])
}

/// The name that a `rid` stands for.
pub fn name_of(id: &str) -> String {
    let hex = id.replace('-', "");
    let bytes = (0..16).map(|i| u8::from_str_radix(&hex[2 * i..2 * i + 2], 16).unwrap());
    String::from_utf8(bytes.filter(|b| *b != 0).collect()).unwrap()
}

/// `r` for a report.
pub fn shown<T: Debug>(r: &Outcome<T>) -> String {
    match r {
        Ok(v) => format!("ok {v:?}"),
        Err(Broken::Error(e)) => format!("error {e:?}"),
        Err(Broken::Panic(m)) => format!("panic {m:?}"),
    }
}

#[cfg(test)]
#[path = "../../../../crates/syncbase-ffi/src/tests.rs"]
mod tests;
