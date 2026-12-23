# The native library in Blood

`syncbase.ffi` is `crates/syncbase-ffi` in Blood: the library behind `packages/swift` and
`packages/kotlin`. It exports the same C functions, with the same checksums, buffers and status
codes, so the sources that UniFFI 0.28 generated work with either library unchanged. Rust stays
the default.

## Build and test

```sh
scripts/build-ffi-blood.sh                 # for this machine; also: macos, ios, android
SYNCBASE_FFI=blood scripts/test-kotlin.sh
SYNCBASE_FFI=blood scripts/test-swift.sh   # on a Mac
```

`blood/compare/ffi` calls either library through its C functions:

```sh
cd blood/compare/ffi
export SYNCBASE_FFI_LIB=/path/to/libsyncbase_ffi.so
cargo test --lib            # the crate's own tests.rs, unchanged
cargo test --test stress    # threads, handlers that throw, objects let go of in use
cargo test --test process   # memory that is not given back
SYNCBASE_FFI_RUST=/path/to/rust/libsyncbase_ffi.so cargo test --test compare
cargo run --release --example bench -- <Rust library> <Blood library>
```

`compare` wants a Rust library that reports panics, so not one of the workspace's release
profile: build it with `CARGO_PROFILE_RELEASE_PANIC=unwind`. Development builds of either library
need more than 512 KB of stack for its deepest input: set `SYNCBASE_FFI_STACK_KB=8192`.

## How a call runs

1. The host calls an export of `exports.blood`. That enters the calling thread into Blood's
   runtime, whichever thread it is, and calls `call` in `abi.blood`.
2. `call` runs `sbffi_run` (`run.blood`), a second export, which does the work. For a method it
   locks the object, takes its value out of a `std.hot` box and puts it back.
3. `call` frees the arguments, lets go of the reference that the host made for the call, and
   writes the status.

`headSeq` and `schemaVersion` skip step 2: each call to an engine leaves both numbers in the
object's header, and they are read there under the same lock.

A trap ends only `sbffi_run`. `call` then reports status 2 with the trap's text, as Rust reports a
panic, and the object is lost: an engine answers `Poisoned` from then on, and a document an
internal error. Its memory is not given back. A stack overflow, or a signal, ends the process.

`state.c` has the header that the host's pointer leads to: a count of references, a lock, and
whether the object is lost.

## When `crates/syncbase-ffi` changes

Generate the Swift and Kotlin again, add the function to `ops.blood`, then:

```sh
python3 blood/ffi/generate.py target/debug/libsyncbase_ffi.so
```
