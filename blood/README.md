# The engine in Blood

The Rust code of Syncbase (`crates/`) written again in [Blood](https://blood-lang.org) 0.0.19.
Both versions live side by side. Rust is the default and the only one we publish. A change to the
engine must land in both, and `bun run test:blood` checks that they still agree.

| Here | In Rust | What it is |
| --- | --- | --- |
| `core` | `crates/syncbase-core` | The engine |
| `yjs` | the crate `yrs` | Yjs documents |
| `wasm`, `wasm-text` | `crates/syncbase-wasm` | The WebAssembly module behind `packages/wasm-blood` |
| `ffi`, `native-store` | `crates/syncbase-ffi` | The library behind the Swift and Kotlin packages ([README](ffi/README.md)) |
| `server` | `crates/syncbase-server` | The HTTP server |
| `trial`, `compare`, `server-tests` | | Programs that give both versions the same work |

`wasm-text` is apart from `wasm` because a package that imports functions from JavaScript cannot
be linked natively, which `blood test` needs.

## Install

```sh
scripts/install-blood.sh          # the pinned compiler, in ~/.blood
export PATH="$HOME/.blood/bin:$PATH"
cd blood && blood pkg fetch       # needed once in a fresh checkout
```

Blood also needs Clang 16 or newer and, for WebAssembly, `wasm-ld` (`apt install clang lld`). On a
Mac, use Xcode 16.4 or newer: 16.0 cannot link what Blood builds. `.agents/setup` does all this.

## Build and test

```sh
cd blood && blood check && blood lint && blood test
bun run test:blood                          # every comparison with Rust; needs both toolchains
bun run test:blood engine --seeds 2000      # one part, longer

scripts/build-wasm-blood.sh                 # packages/wasm-blood/pkg
SYNCBASE_ENGINE=blood bun run test          # the TypeScript tests on that module
SYNCBASE_ENGINE=blood bun run test:fuzz:ts

SYNCBASE_FFI=blood scripts/test-kotlin.sh
SYNCBASE_FFI=blood scripts/test-swift.sh    # on a Mac
```

`blood lint` prints advice about Blood's own packages `http` and `tls`. Only warnings make it fail.

The built module is not in Git. After a fresh checkout, `SYNCBASE_ENGINE=blood` stops with a
message until `scripts/build-wasm-blood.sh` has run. Nothing else needs a Blood binary.

## Use it

- **JavaScript**: `@syncbase/wasm-blood` has the exports of `@syncbase/wasm`. It is private, so it
  works only in this repository. Give its module to a host that takes one as an argument.
  `SYNCBASE_ENGINE` exists only in our test scripts and benchmarks; published packages do not read it.
- **Swift and Kotlin**: link the library of `scripts/build-ffi-blood.sh` in place of the Rust one.
- **Server**: `cd blood && blood build server --release --lto full -o syncbase-server`. It takes
  the options of the Rust server and reads its files. Without `--lto full` it is about a tenth slower. It needs a processor
  with AVX2, unlike the Rust server; `BLOOD_CPU=generic` builds one for any 64-bit x86.

## Differences from Rust

These are on purpose, or known and left. The comparisons allow for them. Anything else that
differs is a bug.

**Queries and live queries**

- A time bucket that starts before the first 64-bit integer is null. Rust wraps around.
- Scans of a derived index accept the keys `NaN` and `inf`. Rust refuses them in some calls.
- `scan_frame` obeys `descending` for a single derived key. Rust ignores it.
- `limit` and `offset` may be larger than 32 bits. Rust refuses that in WebAssembly.
- The size of a search window stops at the largest number. Rust does not check for overflow.
- A partitioned execution must be closed, also after an error, or its cache entries stay in use.
- A live result that holds `NaN` is not sent again when nothing changed. Rust sends it every time.

**Input**

- JSON that serde accepts by position is refused: an array for an object, or a number for the name
  of a variant. No client of ours writes these.
- Some damaged segments that Rust still reads are refused: those that contradict themselves.
- Integers at the end of the 64-bit range are checked more strictly.
- An import under the id of a live import is refused.
- A date text in which a character lies across the end of the day or the second is not a date. Rust
  traps on it.

**Storage**

- Compressed blocks have other bytes, so sizes and checksums of files differ. Each version reads
  the files of the other.
- When a compaction starts with its own CRDT mergers, a compaction that is already running ends
  with the mergers registered on the engine. Rust uses the built-in ones.
- When saving a manifest fails late, the files it names are kept.
- A failed read of the store is reported as one. After it, jobs may read blocks again that Rust has
  in its cache, and counters in file names may differ.
- A store of files writes the new manifest beside the old one before it syncs the log, and puts it
  in place after. Rust writes it after the sync. A crash in between leaves a `manifest.json%t` file,
  which nothing reads.

**Error texts**

- Invalid JSON gets a general message, without serde's detail and position.
- Some messages use other words, such as those for damaged files and failed queries.
- In JavaScript, a number where a string belongs throws `TypeError`, not `RuntimeError`.

**Yjs documents**

Where Yjs and `yrs` differ about what an update does, Blood follows Yjs. Calls that edit a document
follow `yrs`.

- A deletion that arrives before its text waits for it. `yrs` loses it, or part of it. `yrs` also
  skips a deletion that starts in text it has already collected.
- An edit inside an emoji that another peer made turns each half into U+FFFD, as in Yjs. `yrs`
  loses text or stops. An edit made here goes to the next whole character.
- An update that names a parent that is not a type does not fail: its text is dropped, as in Yjs.
- `Y.XmlHook` can be read. `yrs` reads what comes after it wrong.
- A new node at the start of a fragment goes to the start, as in Yjs. `yrs` can put it second.
- A client id over 32 bits is refused; Yjs never makes one. `yrs` cuts it off when it merges. The
  server rejects such a mutation, and the engine refuses it in a local mutation, a batch of the
  server and hydrated rows, before it stores anything. The browser module does not look, because it
  never merges Yjs updates. A store written by Rust that holds such an update opens, and compaction
  leaves the updates of that field as they are.
- JSON objects in marks and attributes have sorted keys. The order in `yrs` is random.

**Swift and Kotlin**

- A command handler that throws, or an internal failure, gives an error. A release build of the
  Rust library ends the app.
- After an internal failure, a document cannot be used again. Rust would go on with it.
- `headSeq` and `schemaVersion` do not wait for a call on another thread: they answer what the last
  call that ended left. Rust waits for the call under way.
- A process can hold about 65,500 objects.
- There are no libraries for Intel Macs, the iOS simulator on them, or 32-bit and x86-64 Android.

**Server**

- After a failed sync or commit, the workspace stops until the server starts again. Rust goes on
  from memory.
- A WebSocket client that does not read is told of a gap and then closed.
- A body over 64 KB is refused before it is read if the token is bad.
- The directories of a new workspace are synced, so a power loss cannot take them away.
- Reads, commits and jobs of a workspace do not wait for one another.
- As many threads as there are cores, at most 8, read the requests and answer the short ones.
  `--threads` is the most that do the rest; they start when they are needed.
