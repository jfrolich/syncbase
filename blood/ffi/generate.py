#!/usr/bin/env python3
"""Write `exports.blood`, the C functions of `syncbase_ffiFFI.h`.

    python3 blood/ffi/generate.py <the Rust library>

The checksums come from the Rust library, which has them from the same scaffolding as the
generated Swift and Kotlin. Run it again when `crates/syncbase-ffi` changes what it exports.
"""
import ctypes, os, re, sys

here = os.path.dirname(os.path.abspath(__file__))
root = os.path.join(here, "..", "..")
header = open(os.path.join(root, "packages/swift/Sources/CSyncbaseFFI/syncbase_ffiFFI.h")).read()
rust = ctypes.CDLL(os.path.abspath(sys.argv[1]))
ops = dict(re.findall(r"const (OP_\w+): u32 = (\d+)", open(os.path.join(here, "ops.blood")).read()))

TYPES = {"uint8_t": "u8", "int8_t": "i8", "uint16_t": "u16", "int16_t": "i16", "uint32_t": "u32", "int32_t": "i32",
         "uint64_t": "u64", "int64_t": "i64", "float": "f32", "double": "f64", "void*": "u64", "RustBuffer": "RustBuffer", "void": ""}
STATUS = "status: std.ffi.MutPtr<RustCallStatus>"
flat = re.sub(r"(?m)^#.*$", "", re.sub(r"//.*", "", header))
found = re.findall(r"(\w+\*?)\s*(?:_Nonnull\s+)?(u?n?i?ffi_\w+)\s*\(([^()]*)\)\s*;", flat)
CALLS, CHECKS, FUTURES = [], [], []


def params(text):
    out = []
    for p in text.split(","):
        p = p.replace("_Nonnull", " ").split()
        if p == ["void"] or not p or p[-1] in ("*out_status", "out_status"): continue
        kind, name = "".join(p[:-1]), p[-1]
        out.append((kind, name))
    return out


def number(kind, name):
    if name == "assoc": return "if assoc < 0 { 1 } else { 0 }"
    if kind == "int8_t": return f"if {name} != 0 {{ 1 }} else {{ 0 }}"
    return name if kind == "uint64_t" else f"{name}.to_u64()"


def answer(kind, reply):
    return {"void": f"let _ = {reply}", "RustBuffer": f"{reply}.buffer", "void*": f"{reply}.n", "uint64_t": f"{reply}.n"}.get(kind) or f"{reply}.n.to_{TYPES[kind]}()"


for kind, name, args in found:
    ret = f" -> {TYPES[kind]}" if TYPES[kind] else ""
    head = f'@export("{name}") pub fn '
    if "_checksum_" in name:
        fn = getattr(rust, name)
        fn.restype = ctypes.c_uint16
        CHECKS.append(f"{head}{name.replace('uniffi_syncbase_ffi_checksum_', 'sum_')}() -> u16 {{ {fn()} }}")
        continue
    if "_rust_future_" in name:
        short = name.replace("ffi_syncbase_ffi_rust_", "")
        if "_complete_" not in name:
            more = ", callback: u64, data: u64" if "_poll_" in name else ""
            FUTURES.append(f"{head}{short}(handle: u64{more}) {{}}")
        else:
            zero = {"": "", "RustBuffer": "no_buffer()", "f32": "0.0", "f64": "0.0"}.get(TYPES[kind], "0")
            FUTURES.append(f"{head}{short}(handle: u64, {STATUS}){ret} {{ {zero} }}")
        continue
    if not name.startswith("uniffi_") or "nativecommandhandler" in name: continue
    what = re.sub(r"^uniffi_syncbase_ffi_fn_", "", name)
    if what.startswith("clone_"):
        CALLS.append(f"{head}{what}(object: u64, {STATUS}) -> u64 {{ provide {{ State }} {{ State.object_retain(object); object }} }}")
        continue
    if what.startswith("free_"):
        op = "OP_DROP_DOC" if "yrsdocument" in what else "OP_DROP_ENGINE"
        CALLS.append(f"{head}{what}(object: u64, {STATUS}) {{ provide {{ State, Inner }} {{ release(object, {op}) }} }}")
        continue
    m = re.match(r"(func|method|constructor)_(?:(syncbasenativeengine|yrsdocument)_)?(\w+)$", what)
    op = "OP_" + ("DOC_" if m[2] == "yrsdocument" else "") + m[3].upper()
    assert op in ops, op
    ps, this, buffers, numbers, sig = params(args), "0", [], [], []
    for k, n in ps:
        if k == "void*":
            this = "object"
            sig.append("object: u64")
        elif k == "RustBuffer":
            buffers.append(n)
            sig.append(f"move {n}: RustBuffer")
        else:
            numbers.append(number(k, n))
            sig.append(f"{n}: {TYPES[k]}")
    if op in ("OP_HEAD_SEQ", "OP_SCHEMA_VERSION"):
        n = answer(kind, f"engine_number(object, {'true' if op == 'OP_HEAD_SEQ' else 'false'})").replace(".n", "")
        CALLS.append(f"{head}engine_{m[3]}(object: u64, {STATUS}){ret} {{ provide {{ State, Inner }} {{ {n} }} }}")
        continue
    fields = [f"{slot}: {b}" for slot, b in zip("abcde", buffers)]
    if numbers: fields.append("n: [" + ", ".join(numbers + ["0"] * (3 - len(numbers))) + "]")
    inner = f"Args {{ {', '.join(fields)} }}" if fields else "Args {}"
    CALLS.append(f"{head}{m[3] if m[1] == 'func' else ('doc_' if m[2] == 'yrsdocument' else 'engine_') + m[3]}({', '.join(sig + [STATUS])}){ret} {{\n"
                 f"    provide {{ std.Unsafe, C, State, Inner }} {{ {answer(kind, f'call({op}, {this}, {inner}, status)')} }}\n}}")

out = ["/// The C functions that the generated Swift and Kotlin call. Written by `generate.py`.", "namespace syncbase.ffi", ""]
out += CALLS
out += ["", "// UniFFI's checks that the sources and the library have the same interface."] + CHECKS
out += ["", "// For asynchronous functions, of which there are none: nothing makes a future, so nothing calls these."] + FUTURES
open(os.path.join(here, "exports.blood"), "w").write("\n".join(out) + "\n")
print(f"{len(CALLS)} calls, {len(CHECKS)} checksums, {len(FUTURES)} future functions")
