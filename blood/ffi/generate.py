#!/usr/bin/env python3
"""Write `exports.c`, the C functions of `syncbase_ffiFFI.h`, and `ops.h`, the numbers of `ops.blood`.

    python3 blood/ffi/generate.py <the Rust library>

The checksums come from the Rust library, which has them from the same scaffolding as the
generated Swift and Kotlin. Run it again when `crates/syncbase-ffi` changes what it exports.
"""
import ctypes, os, re, sys

here = os.path.dirname(os.path.abspath(__file__))
root = os.path.join(here, "..", "..")
header = open(os.path.join(root, "packages/swift/Sources/CSyncbaseFFI/syncbase_ffiFFI.h")).read()
rust = ctypes.CDLL(os.path.abspath(sys.argv[1]))
ops = dict(re.findall(r"const ((?:OP|FIRST|MARK)_\w+): [ui]32 = (\d+)", open(os.path.join(here, "ops.blood")).read()))

flat = re.sub(r"(?m)^#.*$", "", re.sub(r"//.*", "", header))
found = re.findall(r"(\w+\*?)\s*(?:_Nonnull\s+)?(u?n?i?ffi_\w+)\s*\(([^()]*)\)\s*;", flat)
CALLS, CHECKS, FUTURES = [], [], []
SHORT = ["OP_IS_COMPLETE", "OP_PENDING_COUNT", "OP_TAKE_ID_CLASHES", "OP_TAKE_DROPPED_WRITES", "OP_NEXT_WRITES", "OP_PARTITION_SEQS"]


def params(text):
    out = []
    for p in text.split(","):
        p = p.replace("_Nonnull", " ").split()
        if p == ["void"] or not p or p[-1] in ("*out_status", "out_status"): continue
        out.append(("".join(p[:-1]), p[-1]))
    return out


def number(kind, name):
    if name == "assoc": return "assoc < 0"
    return f"{name} != 0" if kind == "int8_t" else name


def function(ret, name, ps, body, status=True):
    sig = ", ".join([f"{k} {n}" for k, n in ps] + (["RustCallStatus *status"] if status else [])) or "void"
    return f"EXPORT {ret} {name}({sig}) {{ {body} }}"


for kind, name, args in found:
    if "_checksum_" in name:
        fn = getattr(rust, name)
        fn.restype = ctypes.c_uint16
        CHECKS.append(function(kind, name, [], f"return {fn()};", False))
        continue
    if "_rust_future_" in name:
        if "_complete_" not in name:
            more = [("void *", "callback"), ("uint64_t", "data")] if "_poll_" in name else []
            FUTURES.append(function("void", name, [("uint64_t", "handle")] + more, " ".join(f"(void){n};" for n in ["handle"] + [m[1] for m in more]), False))
        else:
            zero = {"void": "", "RustBuffer": " return (RustBuffer){0};"}.get(kind, " return 0;")
            FUTURES.append(function(kind, name, [("uint64_t", "handle")], f"(void)handle, (void)status;{zero}"))
        continue
    if not name.startswith("uniffi_") or "nativecommandhandler" in name: continue
    what = re.sub(r"^uniffi_syncbase_ffi_fn_", "", name)
    ps = params(args)
    drop = "OP_DROP_DOC" if "yrsdocument" in what else "OP_DROP_ENGINE"
    if what.startswith("clone_"):
        CALLS.append(function(kind, name, ps, "(void)status; return sbffi_clone(ptr);"))
        continue
    if what.startswith("free_"):
        CALLS.append(function(kind, name, ps, f"(void)status; sbffi_free(ptr, {drop});"))
        continue
    m = re.match(r"(func|method|constructor)_(?:(syncbasenativeengine|yrsdocument)_)?(\w+)$", what)
    op = "OP_" + ("DOC_" if m[2] == "yrsdocument" else "") + m[3].upper()
    assert op in ops, op
    if op in ("OP_HEAD_SEQ", "OP_SCHEMA_VERSION"):
        head = int(op == "OP_HEAD_SEQ")
        CALLS.append(function(kind, name, ps, f"(void)status; {kind} n = ({kind})sbffi_number(ptr, {head}); sbffi_free(ptr, {drop}); return n;"))
        continue
    if op in ("OP_DOC_NEW", "OP_DOC_ENCODE_STATE_VECTOR", "OP_DOC_ENCODE_DIFF"):
        vector = ps[1][1] if op == "OP_DOC_ENCODE_DIFF" else "(RustBuffer){0}"
        own = "sbffi_new_document(status)" if op == "OP_DOC_NEW" else f"sbffi_call_vector({op}, ptr, {vector}, status)"
        CALLS.append(function(kind, name, ps, f"return {own};"))
        continue
    this = "ptr" if any(k == "void*" for k, _ in ps) else "NULL"
    fields = [f".{slot} = {n}" for slot, n in zip("abcde", [n for k, n in ps if k == "RustBuffer"])]
    # Another object is a number here, and let go of after the call.
    others = [n for k, n in ps if k == "void*"][1:]
    numbers = [f"(uintptr_t){n}" for n in others] + [number(k, n) for k, n in ps if k not in ("void*", "RustBuffer")]
    if numbers: fields.append(".n = {" + ", ".join(numbers) + "}")
    if op == "OP_GET":
        CALLS.append(function(kind, name, ps, f"return sbffi_call_get({', '.join(n for _, n in ps)}, status);"))
        continue
    call = f"{'sbffi_call_short' if op in SHORT else 'sbffi_call'}({op}, {this}, &(struct args){{{', '.join(fields) or '0'}}}, status)"
    back = {"void": "{};", "RustBuffer": "return {}.buffer;", "void*": "return (void *)(uintptr_t){}.n;"}.get(kind, f"return ({kind}){{}}.n;")
    CALLS.append(function(kind, name, ps, back.format(call) + "".join(f" sbffi_free({n}, OP_DROP_ENGINE);" for n in others)))

out = ["// The C functions that the generated Swift and Kotlin call. Written by `generate.py`.", '#include "boundary.h"', ""]
out += CALLS
out += ["", "// UniFFI's checks that the sources and the library have the same interface."] + CHECKS
out += ["", "// For asynchronous functions, of which there are none: nothing makes a future, so nothing calls these."] + FUTURES
open(os.path.join(here, "exports.c"), "w").write("\n".join(out) + "\n")
numbers = ["// The numbers of `ops.blood`. Written by `generate.py`.", "#pragma once"] + [f"#define {k} {v}" for k, v in ops.items()]
open(os.path.join(here, "ops.h"), "w").write("\n".join(numbers) + "\n")
print(f"{len(CALLS)} calls, {len(CHECKS)} checksums, {len(FUTURES)} future functions")
