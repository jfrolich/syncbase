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
cargo run --release --example bench -- <Rust library> <Blood library>      # speed
cargo run --release --example memory -- <Rust library> <Blood library>     # memory, each in its own process
```

`compare` also takes random histories through both libraries: replicas on files that change hands,
are damaged, run out of room or are left by a kill. `SYNCBASE_FFI_SEEDS` sets how many (200).
`compare` wants a Rust library that reports panics, so not one of the workspace's release
profile: build it with `CARGO_PROFILE_RELEASE_PANIC=unwind`. Development builds of either library
need more than 512 KB of stack for its deepest input: set `SYNCBASE_FFI_STACK_KB=8192`.

## How a call runs

1. The host calls a C function of `exports.c`, which calls `sbffi_call` in `boundary.c`.
2. That calls `sbffi_run` (`run.blood`), an export of Blood, which does the work. It enters the
   calling thread into Blood's runtime, whichever thread it is, and sets the point to which a trap
   returns. For a method it locks the object, takes its value out of a `std.hot` box and puts it
   back. `get`, which apps call most, and the state vector and the diffs of a document have
   shorter exports of their own, `sbffi_get`, `sbffi_state_vector` and `sbffi_encode_diff`: for them
   `boundary.c` holds the lock.
3. `sbffi_call` frees the arguments, lets go of the reference that the host made for the call, and
   writes the status.

What needs no Blood stays in C, since entering Blood takes tens of nanoseconds: buffers, copies of
a pointer, new documents, and `headSeq` and `schemaVersion`. A new document has only a client id: its
first call makes the Blood value. Each call to an engine leaves these two numbers in the
object's header. They are read there without the lock, so while another thread's call is under way
they answer what the last call left, where Rust waits for that call to end.

The header also has what clients ask after each page: how many writes are pending and the number of
the last one, whether the replica is complete, whether there are clashes or dropped writes to take,
and the text of `partitionSeqs` if it is short. `sbffi_call_short` reads these with the lock, as
Rust does. It enters Blood only if there is more to tell.

A trap ends only the export. `sbffi_call` then reports status 2 with the trap's text, as Rust
reports a panic, and the object is lost: an engine answers `Poisoned` from then on, and a document
an internal error. Its memory is not given back. A stack overflow, or a signal, ends the process.

The engine of a load (`beginLoad`) is an object like any other, which another thread may fill meanwhile.
It holds the engine it is for, whose stores and command handler it uses, and it keeps no log.

`boundary.c` also has the header that the host's pointer leads to: a count of references, a lock,
and whether the object is lost.

Blood exports only its own functions from a library, so `blood build syncbase.ffi` alone does not
make one that the hosts can use. `scripts/build-ffi-blood.sh` adds the C functions: to a shared
library through `cc.sh`, and to an archive by making its one object itself. It checks the result.

## When `crates/syncbase-ffi` changes

Generate the Swift and Kotlin again, add the function to `ops.blood`, then:

```sh
python3 blood/ffi/generate.py target/debug/libsyncbase_ffi.so
```
