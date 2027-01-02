# The engine

Syncbase's engine, in [Blood](https://blood-lang.org) 0.0.30: the module in `@syncbase/wasm`, the library
behind Swift and Kotlin, and the native server. It was ported from Rust, which comments here still
mention where that explains the code.

| Here | What it is |
| --- | --- |
| `core` | The engine |
| `yjs` | Yjs documents |
| `wasm`, `wasm-text` | The WebAssembly module of `packages/wasm` |
| `ffi`, `native-store` | The library behind the Swift and Kotlin packages ([README](ffi/README.md)) |
| `server`, `server-main` | The HTTP server, and the program that runs it |
| `server-tests` | Its tests, over HTTP and WebSockets |
| `trial`, `compare` | Programs that give two versions of the engine the same work |

`wasm-text` is apart from `wasm` because a package that imports functions from JavaScript cannot
be linked natively, which `blood test` needs. `ffi` uses its words for refused queries. `server-main` is apart
from `server` because no other package can use one with a `main`, and `compare/server-probe` uses `server`.

## Install

```sh
scripts/install-blood.sh          # the pinned compiler, in ~/.blood
export PATH="$HOME/.blood/bin:$PATH"
cd blood && blood pkg fetch       # needed once in a fresh checkout
```

Blood also needs Clang 16 or newer, on or for 64-bit ARM Clang 18 or newer (Android NDK r27), and, for
WebAssembly, `wasm-ld` (`apt install clang lld`). On a Mac, use Xcode 16.4 or newer. `.agents/setup` does all this.

## Build and test

```sh
cd blood && blood check && blood lint && blood test
bun run test:blood                          # the same, and every comparison with the earlier version
bun run test:blood engine --seeds 2000      # one part, longer
bun run test:blood fuzz --fuzz 180          # the fuzzer, with that many seconds for each target
bun run test:blood --base v0.0.18           # with the version of a commit or a tag

scripts/build-wasm.sh                       # packages/wasm/pkg, which is in Git
bun run test && bun run test:fuzz:ts        # the TypeScript tests on that module

scripts/test-kotlin.sh
scripts/test-swift.sh                       # on a Mac or Linux
```

`blood lint` prints advice about Blood's own packages `http` and `tls`. Only warnings make it fail.

Two files look for input that the engine does not expect. `core/fuzz_tests.blood` has the targets of
`blood test --fuzz`, which keeps what reached new code and changes it further. It runs on Blood's VM, which
stops at any read outside of a buffer but makes only some hundred cases a second. So its test "random input"
runs the same targets natively on random draws, many times as fast. The VM has no atomics either, so a whole
engine cannot run there: "random queries" tests its queries natively, after random writes.
`core/damage_tests.blood` damages good files at random, natively too. CI runs all of them every night, with
other input each time.

The earlier version is the one that the branch left main at. A comparison fails at the first answer that
differs, so a change that is meant to give other answers fails too: see that nothing else differs.

After a change to the engine, run `scripts/build-wasm.sh` and commit `packages/wasm/pkg`.

## Use it

- **JavaScript**: `@syncbase/wasm`. The module needs WebAssembly SIMD, which browsers have had since
  Chrome 91, Firefox 89 and Safari 16.4.
- **Swift and Kotlin**: link the library of `scripts/build-ffi.sh`.
- **Server**: `cd blood && blood build server-main --release --lto full -o syncbase-server`. It takes
  the commands `flush`, `settle` and `describe` on standard input, and over HTTP (`/_admin/flush` and so on) only with `--dev-auth`.
  Without `--lto full` it is about a tenth slower. It needs a processor with AVX2;
  `BLOOD_CPU=generic` builds one for any 64-bit x86.

## Known limits

These are on purpose, or known and left.

**Queries and live queries**

- A partitioned execution must be closed, also after an error, or its cache entries stay in use.
- Once the head is the last sequence number of all, 2^64-1, a write with a command runs every live
  query again, also one that keeps an earlier result until the server answers.

**Input and damaged files**

- JSON must name what it means: an array for an object, or a number for the name of a variant, is refused.
- Segments that contradict themselves are refused.
- The rows that no loaded list holds (`uncovered_rows`, `held_slices`, `trim_replica`) are found
  without decoding all of each row, so damage to the rest of a row does not show there.
- The footer of a segment mostly comes from the copy of its place and checksum at the end of the file. A store
  whose manifest has another checksum by damage can therefore open. The footer itself is checked.
- A scan skips a segment by the range of keys that the manifest gives for it. With damage to that
  range it can miss rows.

**Storage**

- When a compaction starts with its own CRDT mergers, a compaction that is already running ends
  with the mergers registered on the engine.
- A read of a row in memory does not look at its flushed version, which it contains, so it does not fail
  if the segment of that is damaged.
- A store of files writes the new manifest beside the old one before it syncs the log, and puts it
  in place after. A crash in between leaves a `manifest.json%t` file, which nothing reads. An unsent
  write (`wal/pending`) goes in place the same way.

**Error texts**

- Invalid JSON gets a general message, without the position.
- In JavaScript, a number where a string belongs throws `TypeError`.

**Yjs documents**

- The keys of an object in a mark are written in order.
- A damaged block can name a text and an attribute as its two neighbors. The text stays, as in Yjs.
- A block can wait for one of this very client, if an app used a client id twice. It is added with
  the edit that makes the missing one.

**Swift and Kotlin**

- A command handler that throws, or an internal failure, gives an error. After an internal failure, a
  document cannot be used again.
- `headSeq` and `schemaVersion` do not wait for a call on another thread: they answer what the last
  call that ended left.
- A process can hold about 65,500 objects.
- There are no libraries for Intel Macs, the iOS simulator on them, or 32-bit and x86-64 Android.

**Server**

- A WebSocket client that does not read is told of a gap once 1 MB waits for it.
- The texts of errors have no details, and nothing is written to standard error about them.
- The answer to a WebSocket handshake of another version than 13 has no text, and the connection
  ends with it.
- A URL with characters that must be encoded, such as `{`, gets 400.
- `--host` takes an IPv4 address only.
- `--lanes` groups of threads share the workspaces.
- As many threads as there are cores, at most 8, read the requests and answer the short ones.
  `--threads` is the most that do the rest; they start when they are needed.
- Of `--cache-mb`, half is for blocks of rows and a quarter for footers, index blocks, lists and row
  ids. All threads of a workspace share these. The rest is for the writer and for what each reader has
  of its own, until nobody reads and it moves to the shared part.
