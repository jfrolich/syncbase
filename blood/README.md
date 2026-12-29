# The engine

Syncbase's engine, in [Blood](https://blood-lang.org) 0.0.19. It is what we publish: the module in
`@syncbase/wasm`, the library behind Swift and Kotlin, and the native server. The Rust code
(`crates/`) that it was ported from is its reference. A change to the engine must land in both,
and `bun run test:blood` checks that they still agree.

| Here | In Rust | What it is |
| --- | --- | --- |
| `core` | `crates/syncbase-core` | The engine |
| `yjs` | the crate `yrs` | Yjs documents |
| `wasm`, `wasm-text` | `crates/syncbase-wasm` | The WebAssembly module of `packages/wasm` |
| `ffi`, `native-store` | `crates/syncbase-ffi` | The library behind the Swift and Kotlin packages ([README](ffi/README.md)) |
| `server` | `crates/syncbase-server` | The HTTP server |
| `trial`, `compare`, `server-tests` | | Programs that give both versions the same work |

`wasm-text` is apart from `wasm` because a package that imports functions from JavaScript cannot
be linked natively, which `blood test` needs. `ffi` uses its words for refused queries.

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
bun blood/compare/binding.ts                # the two WebAssembly packages as JavaScript sees them

scripts/build-wasm.sh                       # packages/wasm/pkg, which is in Git
bun run test && bun run test:fuzz:ts        # the TypeScript tests on that module
SYNCBASE_ENGINE=rust bun run test           # the same on the Rust one (packages/wasm-rust)

scripts/test-kotlin.sh                      # SYNCBASE_FFI=rust for the Rust library and server
scripts/test-swift.sh                       # on a Mac or Linux
```

`blood lint` prints advice about Blood's own packages `http` and `tls`. Only warnings make it fail.

After a change to the engine, run `scripts/build-wasm.sh` and commit `packages/wasm/pkg`.
`SYNCBASE_ENGINE` exists only in our test scripts and benchmarks; published packages do not read it.

## Use it

- **JavaScript**: `@syncbase/wasm`. The module needs WebAssembly SIMD, which browsers have had since
  Chrome 91, Firefox 89 and Safari 16.4.
- **Swift and Kotlin**: link the library of `scripts/build-ffi.sh`.
- **Server**: `cd blood && blood build server --release --lto full -o syncbase-server`. It takes
  the options of the Rust server and reads its files. Both take the commands `flush`, `settle` and
  `describe` on standard input, and over HTTP (`/_admin/flush` and so on) only with `--dev-auth`.
  Without `--lto full` it is about a tenth slower. It needs a processor with AVX2, unlike the Rust
  server; `BLOOD_CPU=generic` builds one for any 64-bit x86.

## Differences from Rust

These are on purpose, or known and left. The comparisons allow for them. Anything else that
differs is a bug.

**Queries and live queries**

- A partitioned execution must be closed, also after an error, or its cache entries stay in use.
- Once the head is the last sequence number of all, 2^64-1, a write with a command runs every live
  query again, also one that keeps an earlier result until the server answers.

**Input**

- JSON that serde accepts by position is refused: an array for an object, or a number for the name
  of a variant. No client of ours writes these.
- Some damaged segments that Rust still reads are refused: those that contradict themselves.
- The rows that no loaded list holds (`uncovered_rows`, `held_slices`, `trim_replica`) are found
  without decoding all of each row. With a damaged segment Rust can fail there and Blood not.
- Rust finds the footer of a segment by the manifest and checks it against the checksum there. Blood
  mostly uses the copy of both at the end of the segment, so it can open a store whose manifest
  has another checksum by damage. The footer itself is checked in both.
- A scan skips a segment by the range of keys that the manifest gives for it. With damage to that
  range it can miss rows that Rust, which looks at the blocks, still finds.
- Integers at the end of the 64-bit range are checked more strictly.

**Storage**

- Compressed blocks have other bytes, so sizes and checksums of files differ. Each version reads
  the files of the other.
- When a compaction starts with its own CRDT mergers, a compaction that is already running ends
  with the mergers registered on the engine. Rust uses the built-in ones.
- A failed read of the store is reported as one. After it, jobs may read blocks again that Rust has
  in its cache, and counters in file names may differ.
- A read of a row in memory does not look at its flushed version, which it contains. If the segment
  of that is damaged or cannot be read, the read can fail in Rust and not in Blood.
- A store of files writes the new manifest beside the old one before it syncs the log, and puts it
  in place after. Rust writes it after the sync. A crash in between leaves a `manifest.json%t` file,
  which nothing reads. An unsent write (`wal/pending`) goes in place the same way.

**Error texts**

- Invalid JSON gets a general message, without serde's detail and position.
- Some messages use other words, such as those for damaged files and failed queries.
- Of a Yjs update with two faults, another one can be named.
- In JavaScript, a number where a string belongs throws `TypeError`, not `RuntimeError`.

**Yjs documents**

Both follow Yjs in what an update does, and `yrs` in where an edit made here goes.

- Rust refuses an update with a value nested over 512 deep.
- `yrs` writes the keys of an object in a mark in random order. Blood sorts them. Both read them
  sorted.
- A damaged block can name a text and an attribute as its two neighbors. `yrs` then deletes that
  text. Blood keeps it, as Yjs does.
- A block can wait for one of this very client, if an app used a client id twice. Blood adds it with
  the edit that makes the missing one, Rust with the next update.

**Swift and Kotlin**

- A command handler that throws, or an internal failure, gives an error. A release build of the
  Rust library ends the app. Our Swift package turns what an app's command throws into an error
  itself, so only an app that uses the generated bindings directly sees this.
- After an internal failure, a document cannot be used again. Rust would go on with it.
- `headSeq` and `schemaVersion` do not wait for a call on another thread: they answer what the last
  call that ended left. Rust waits for the call under way.
- A process can hold about 65,500 objects.
- There are no libraries for Intel Macs, the iOS simulator on them, or 32-bit and x86-64 Android.

**Server**

- A WebSocket client that does not read is told of a gap once 1 MB waits for it. Rust tells it once
  it is 1,024 groups of commits behind.
- `limit` and `offset` of 2^32 and more are taken. Rust answers 400.
- The texts of errors have no details. Rust also hides those of a 500 from clients, but writes them
  to standard error.
- The answer to a WebSocket handshake of another version than 13 has no text, and the connection
  ends with it.
- A URL with characters that must be encoded, such as `{`, gets 400.
- `--host` takes an IPv4 address only.
- `--lanes` groups of threads share the workspaces. In Rust each workspace has its own threads.
- As many threads as there are cores, at most 8, read the requests and answer the short ones.
  `--threads` is the most that do the rest; they start when they are needed.
- Of `--cache-mb`, half is for blocks of rows and a quarter for footers, index blocks, lists and row
  ids. All threads of a workspace share these. The rest is for the writer and for what each reader has
  of its own, until nobody reads and it moves to the shared part. In Rust all of it is one shared cache.
