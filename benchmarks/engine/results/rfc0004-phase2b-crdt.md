# Remote CRDT edit on the main thread: rfc0004-phase2b-crdt

Bun 1.4.0. A Yjs document folded into a checkpoint, opened in a tab of an in-process host; a third client types 40 characters, each a server batch with its update. Times are the tab's port handlers only.

| Document | First open (tab ms / bytes) | Edit p50 | Edit p95 | Edit max | Bytes to tab per edit (p95) | Updates applied per edit | Converged |
|---|---|---|---|---|---|---|---|
| 10 KB | 0.04 / 10442 | 0.030 ms | 0.060 ms | 0.062 ms | 685 | 1 | true |
| 100 KB | 0.04 / 100443 | 0.021 ms | 0.045 ms | 0.053 ms | 685 | 1 | true |
| 1 MB | 0.06 / 1000442 | 0.023 ms | 0.044 ms | 0.055 ms | 685 | 1 | true |
