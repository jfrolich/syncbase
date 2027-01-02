"""The native library as the generated Swift and Kotlin see it: each call goes through the C functions
of the shared library in SYNCBASE_FFI_LIB, or of another one that `Library` loads beside it.
See `../../ffi/README.md`.
"""
import ctypes
from ctypes import POINTER, byref, c_char_p, c_int8, c_int32, c_uint32, c_uint64, c_void_p
import functools
import itertools
import json
import os
from pathlib import Path
import sys
import threading
import traceback
from typing import NamedTuple

sys.path.append(str(Path(__file__).resolve().parents[1]))
from rows import name_of, rid  # noqa: E402, F401


class Buffer(ctypes.Structure):
    _fields_ = [('capacity', c_uint64), ('len', c_uint64), ('data', c_void_p)]


class ForeignBytes(ctypes.Structure):
    _fields_ = [('len', c_int32), ('data', c_char_p)]


class Status(ctypes.Structure):
    _fields_ = [('code', c_int8), ('error', Buffer)]


APPLY = ctypes.CFUNCTYPE(None, c_uint64, Buffer, Buffer, Buffer, Buffer, Buffer, POINTER(Buffer), POINTER(Status))
FREE = ctypes.CFUNCTYPE(None, c_uint64)


class HandlerTable(ctypes.Structure):
    _fields_ = [('apply', APPLY), ('free', FREE)]


class FfiError(Exception):
    """An error that the interface has a name for."""
    says = '{}'

    def __init__(self, msg=''):
        super().__init__(self.says.format(msg))
        self.msg = msg


class EngineError(FfiError):
    says = 'engine error: {}'


class InvalidJson(FfiError):
    says = 'invalid JSON: {}'


class YrsError(FfiError):
    says = 'yrs error: {}'


class Stale(FfiError):
    says = 'the rows were fetched before others were taken away: fetch them again'


class Poisoned(FfiError):
    says = 'engine lock poisoned'


ERRORS = {1: EngineError, 2: InvalidJson, 3: YrsError, 4: Stale, 5: Poisoned}


class Panic(Exception):
    """A call broke off. The hosts throw an internal error, so this is no `FfiError`."""


class Slice(NamedTuple):
    """One list of a partial model."""
    model: str
    index: str
    key: str


def dump(v):
    return json.dumps(v, ensure_ascii=False, separators=(',', ':'))


def load(text):
    def refuse(word):
        raise ValueError(f'{word} is no JSON')
    return json.loads(text, parse_constant=refuse)


def or_abort(f):
    """Python only prints what is raised where C calls it, or in `__del__`. Here it ends the process."""
    @functools.wraps(f)
    def run(*args):
        try:
            return f(*args)
        except BaseException:
            traceback.print_exc()
            sys.stderr.flush()
            os.abort()
    return run


# What crosses. A signature names the types of the arguments and, behind `>`, of the answer: numbers, bool,
# text, bytes, slice, object (a reference of its own for the call), and `x?` and `x[]` of those in a buffer.

class Reader:
    def __init__(self, data):
        self.data, self.at = data, 0

    def take(self, n):
        out = self.data[self.at:self.at+n]
        assert len(out) == n, 'the buffer is too short'
        self.at += n
        return out

    def number(self, n):
        return int.from_bytes(self.take(n), 'big')

    def end(self, value):
        assert self.at == len(self.data), f'{len(self.data)-self.at} bytes too many'
        return value


def pack(kind, v):
    if kind.endswith('?'):
        return b'\0' if v is None else b'\1' + pack(kind[:-1], v)
    if kind.endswith('[]'):
        return len(v).to_bytes(4, 'big') + b''.join(pack(kind[:-2], x) for x in v)
    if kind in ('u32', 'u64'):
        return v.to_bytes(int(kind[1:])//8, 'big')
    if kind == 'slice':
        return b''.join(pack('text', x) for x in v)
    data = v.encode() if kind == 'text' else bytes(v)
    return len(data).to_bytes(4, 'big') + data


def unpack(kind, r):
    if kind.endswith('?'):
        return unpack(kind[:-1], r) if r.number(1) == 1 else None
    if kind.endswith('[]'):
        return [unpack(kind[:-2], r) for _ in range(r.number(4))]
    if kind in ('u32', 'u64'):
        return r.number(int(kind[1:])//8)
    if kind == 'slice':
        return Slice(*(unpack('text', r) for _ in range(3)))
    data = r.take(r.number(4))
    return data.decode() if kind == 'text' else data


def to_bool(c):
    assert c in (0, 1), c
    return c == 1


NUMBERS = dict(i8=c_int8, u32=c_uint32, u64=c_uint64)


def crossing(lib, kind):
    """The C type, the way there and the way back."""
    if kind in NUMBERS:
        return NUMBERS[kind], int, int
    if kind == 'none':
        return None, None, lambda _: ()
    if kind == 'bool':
        return c_int8, int, to_bool
    if kind == 'object':
        return c_uint64, lambda o: o.this(), None
    if kind == 'text':
        return Buffer, lambda s: lib.buffer(s.encode()), lambda b: lib.take(b).decode()

    def lift(b):
        r = Reader(lib.take(b))
        return r.end(unpack(kind, r))
    return Buffer, lambda v: lib.buffer(pack(kind, v)), lift


FN = 'uniffi_syncbase_ffi_fn_'
handlers, handler_ids = {}, itertools.count(1)


class Library:
    """A loaded library. Its methods are the functions of the interface."""

    def __init__(self, path):
        self.c = ctypes.CDLL(os.path.abspath(path))
        self.bound, self.turns = {}, itertools.count()
        self.alloc, self.from_bytes, self.free = (self.c[f'ffi_syncbase_ffi_rustbuffer_{f}'] for f in ('alloc', 'from_bytes', 'free'))
        self.alloc.argtypes, self.alloc.restype = [c_uint64, POINTER(Status)], Buffer
        self.from_bytes.argtypes, self.from_bytes.restype = [ForeignBytes, POINTER(Status)], Buffer
        self.free.argtypes, self.free.restype = [Buffer, POINTER(Status)], None
        # The library keeps the address of the table.
        self.table = HandlerTable(APPLY(or_abort(self.apply)), FREE(or_abort(self.free_handler)))
        init = self.c[FN + 'init_callback_vtable_nativecommandhandler']
        init.argtypes, init.restype = [POINTER(HandlerTable)], None
        init(byref(self.table))

    def buffer(self, data):
        """A buffer with `data`: made from it as Swift does, or first made and then filled, with room to
        spare, as Kotlin does."""
        st = Status()
        if next(self.turns) % 2:
            size = len(data) + len(data) % 3
            b = self.alloc(size, byref(st))
            assert b.data and b.len == size
            ctypes.memmove(b.data, data, len(data))
        else:
            b = self.from_bytes(ForeignBytes(len(data), data), byref(st))
            assert b.len == len(data)
        assert st.code == 0 and b.capacity >= b.len
        b.len = len(data)
        return b

    def take(self, b):
        """Copy a buffer and free it, as the hosts do."""
        data, st = ctypes.string_at(b.data, b.len) if b.len else b'', Status()
        self.free(b, byref(st))
        assert st.code == 0
        return data

    def bind(self, symbol, signature):
        takes, gives = signature.split('>')
        takes, gives = [crossing(self, k) for k in takes.split()], crossing(self, gives.strip())
        f = self.c[symbol]
        f.argtypes, f.restype = [t[0] for t in takes] + [POINTER(Status)], gives[0]
        bound = self.bound[symbol, signature] = f, [t[1] for t in takes], gives[2]
        return bound

    def call(self, symbol, signature, *args):
        """Call a function of the interface. Optional arguments at the end may be left out."""
        f, lower, lift = self.bound.get((symbol, signature)) or self.bind(symbol, signature)
        args += (None,)*(len(lower)-len(args))
        assert len(args) == len(lower), symbol
        st = Status()
        out = f(*[to(x) for to, x in zip(lower, args)], byref(st))
        if st.code == 1:
            r = Reader(self.take(st.error))
            kind = ERRORS[r.number(4)]
            raise r.end(kind() if kind in (Stale, Poisoned) else kind(unpack('text', r)))
        if st.code:
            assert st.code == 2, st.code
            raise Panic(self.take(st.error).decode())
        return lift(out)

    def open(self, schema, directory=None):
        return Engine(self, self.call(FN + 'constructor_syncbasenativeengine_open', 'text text? > u64', schema, directory))

    def open_with_commands(self, schema, directory, commands, handled, handler=None):
        """`handler` has a method `apply(name, model, id, current, payload)`, called on the thread of the call."""
        handle = None
        if handler is not None:
            handle = next(handler_ids)
            handlers[handle] = handler
        del handler  # An error that is raised here must not keep it.
        return Engine(self, self.call(FN + 'constructor_syncbasenativeengine_open_with_commands', 'text text? text? text[] u64? > u64',
                                      schema, directory, commands, handled, handle))

    def document(self, update=None):
        if update is None:
            return Document(self, self.call(FN + 'constructor_yrsdocument_new', '> u64'))
        return Document(self, self.call(FN + 'constructor_yrsdocument_from_update', 'bytes > u64', update))

    def apply(self, handle, name, model, id, current, payload, out, status):
        name, model, id, payload = (self.take(b).decode() for b in (name, model, id, payload))
        r = Reader(self.take(current))
        current = r.end(unpack('text?', r))
        try:
            out[0] = self.buffer(handlers[handle].apply(name, model, id, current, payload).encode())
        except Exception as e:
            status[0].code, status[0].error = 2, self.buffer(str(e).encode())

    @staticmethod
    def free_handler(handle):
        del handlers[handle]  # A handler that is freed twice is not there.


class Native:
    """The host's side of an object: every call hands over a reference of its own."""

    def __init__(self, lib, at):
        self.lib, self.at, self.calls, self.lock = lib, at, 0, threading.Lock()

    def this(self):
        p = self.lib.call(f'{FN}clone_{self.kind}', 'u64 > u64', self.at)
        with self.lock:
            self.calls += 1
        return p

    def let_go(self):
        """Free the host's reference now, though calls may be under way; none may follow."""
        with self.lock:
            at, self.at = self.at, None
        if at is not None:
            self.lib.call(f'{FN}free_{self.kind}', 'u64 > none', at)

    __del__ = or_abort(let_go)

    def call(self, name, signature, *args):
        return self.lib.call(f'{FN}method_{self.kind}_{name}', 'object ' + signature, self, *args)


class Engine(Native):
    kind = 'syncbasenativeengine'

    def begin_load(self):
        return Engine(self.lib, self.call('begin_load', '> u64'))

    def replace(self, rows, head, partitions, groups, lists=()):
        """A whole load: a bootstrap, and `lists` without rows."""
        loading = self.begin_load()
        loading.load_snapshot(rows, head, partitions, groups)
        for s in lists:
            loading.hydrate_slice(s, '[]', loading.read_token())
        return self.finish_load(loading)

    def query_with_broken_filter(self, spec):
        """What no host sends: an empty buffer where an optional text belongs, which breaks off a call
        that has the object locked."""
        return self.call('query_json', 'text text > text', spec, '')


class Document(Native):
    kind = 'yrsdocument'

    def insert_with_broken_marks(self):
        return self.call('xml_text_insert', 'text u32[] u32 text text > bytes', 'f', [0], 0, 'x', '')


def methods(cls, call, names, prefix=''):
    def add(name, signature):
        def method(self, *args):
            return getattr(self, call)(prefix + name, signature, *args)
        method.__name__ = name
        assert not hasattr(cls, name), name
        setattr(cls, name, method)
    for line in names.strip().splitlines():
        name, signature = line.split(':')
        add(name.strip(), signature.strip())


methods(Library, 'call', '''
    client_mutations_from_engine: text > text
    client_query_result_from_engine: text text > text
    client_rows_from_engine: text > text
    decode_wire_json: bytes > text
    encode_wire_json: text > bytes
    engine_batch_from_server: text u64 > text?
    engine_op_from_client: text > text
    engine_query_spec_from_client: text > text
    engine_rows_from_server: text > text
    eval_declarative_command: text text? text > text
    eval_sync_groups: text text > text
    merge_builtin_crdt: text bytes[] > bytes
    merge_yrs_updates: bytes[] > bytes
    schema_json_from_lockfile: text > text
    subscription_hash: text text text > u32
''', FN + 'func_')

methods(Engine, 'call', '''
    aggregate_in_overlay_json: text text text? > text
    aggregate_json: text text? > text
    apply_local: text text > text
    apply_local_to_overlay: text text text > text
    apply_server_batch: text > text
    clear: > none
    compact_all: u64 > text?
    confirm_groups: text[] > text
    count_query_in_overlay_json: text text text? > u64
    count_query_json: text text? > u64
    covers_groups: text[] > bool
    create_overlay: text bool > none
    discard_overlay: text > bool
    evict_rows: text > text
    explain_in_overlay_json: text text text? bool > text
    explain_json: text text? bool > text
    finish_load: object > none
    flush_l0: > text?
    get: text text > text?
    head_seq: > u64
    held_slices: > slice[]
    hydrate_rows: text u64? > text
    hydrate_slice: slice? text u64 > text
    instant_models: > text[]
    is_complete: > bool
    list_overlays: > text[]
    load_snapshot: text u64 text text[] > none
    next_writes: u64 > text
    note: > text
    partition_seqs: > text
    pending_count: > u64
    pending_mutations_json: > text
    promote_overlay: text > text
    purge_unauthorized_rows: text[] > text
    query_in_overlay_json: text text text? > text
    query_json: text text? > text
    read_token: > u64
    scan_index: text text text > text
    scan_index_range: text text text? text? bool bool u32? bool > text
    scan_model: text > text
    schema_version: > u32
    search_full_text: text text text u32? > text
    set_note: text > none
    set_schema_version: u32 > none
    take_dropped_writes: > text
    take_id_clashes: > text
''')

methods(Document, 'call', '''
    apply_update: bytes > none
    client_id: > u64
    delete_text: text u32 u32 > bytes
    encode_diff: bytes > bytes
    encode_state_as_update: > bytes
    encode_state_vector: > bytes
    get_text: text > text
    get_xml_fragment_json: text > text
    get_xml_fragment_plain_text: text > text
    insert_text: text u32 text > bytes
    set_text: text text > bytes
    xml_delete_children: text u32[] u32 u32 > bytes
    xml_insert_nodes_json: text u32[] u32 text > bytes
    xml_relative_position_json: text u32[] u32 i8 > text?
    xml_replace_fragment_json: text text > bytes
    xml_resolve_relative_position_json: text text > text?
    xml_set_element_attr: text u32[] text text > bytes
    xml_text_delete: text u32[] u32 u32 > bytes
    xml_text_format: text u32[] u32 u32 text > bytes
    xml_text_insert: text u32[] u32 text text? > bytes
''')


@functools.cache
def current():
    path = os.environ.get('SYNCBASE_FFI_LIB')
    if not path:
        sys.exit('set SYNCBASE_FFI_LIB to a shared library')
    return Library(path)


def result(f, *args):
    """What a call answers, for a report. A call that breaks off raises."""
    try:
        v = f(*args)
    except FfiError as e:
        return f'error {type(e).__name__} {dump(e.msg)}'
    return f'ok {dump(v) if isinstance(v, str) else v}'


def shown(f, *args):
    """The same for a call that may break off."""
    try:
        return result(f, *args)
    except Panic as e:
        return f'panic {dump(str(e))}'


class Task(threading.Thread):
    """A thread that hands on what it returns or raises."""

    def __init__(self, f, *args):
        super().__init__()
        self.f, self.args, self.out, self.why = f, args, None, None
        self.start()

    def run(self):
        try:
            self.out = self.f(*self.args)
        except BaseException as e:
            self.why = e
        finally:
            del self.f, self.args

    def result(self):
        self.join()
        if self.why:
            raise self.why
        return self.out


def at_once(n, f):
    """Run `f(0)` to `f(n-1)`, each on a new thread."""
    tasks = [Task(f, i) for i in range(n)]
    for t in tasks:
        t.join()
    return [t.result() for t in tasks]
