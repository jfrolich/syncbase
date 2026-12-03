# Segment v8: prefix-compressed row keys in data blocks

```text
cargo run --release -p syncbase-core --example segment_key_prefix
```

`crates/syncbase-core/examples/segment_key_prefix.rs` writes each corpus twice with the default 16 KB blocks: with `SegmentBuilder` (v8, keys prefix-compressed against the previous key of the block) and with a writer in the example that encodes every key whole (`u32 len, model, u32 len, id`). Rows, document ids, LZ4 and the block-filling rule are the same. On `origin/main` (`b2b0906`, segment v7) the example's whole-key writer produced blocks byte-identical to `SegmentBuilder` for every corpus, so the "v7" column is what v7 stored.

Corpora come from a fixed seed, so sizes are exact and reproducible. Times are from one machine: a 2 vCPU cloud sandbox (Intel Xeon 2.6 GHz), rustc 1.97.1, release profile, best pass of each decoder.

Each cell is v7 / v8 (change).

| corpus | rows | blocks | raw B/row | stored B/row | file | decode ns/row |
| --- | --- | --- | --- | --- | --- | --- |
| UUIDv4 ids, `Issue`, short fields | 50000 | 869 / 825 | 282.3 / 268.3 (-5.0%) | 167.5 / 166.6 (-0.5%) | -0.6% | 810 / 823 (+1.5%) |
| UUIDv4 ids, `Issue`, with a description | 50000 | 3847 / 3847 | 1226.4 / 1212.8 (-1.1%) | 1030.0 / 1028.3 (-0.2%) | -0.2% | 1538 / 1585 (+3.0%) |
| UUIDv7 ids, `Issue`, short fields | 50000 | 868 / 804 | 282.3 / 260.7 (-7.6%) | 158.9 / 157.8 (-0.7%) | -0.7% | 788 / 797 (+1.1%) |
| UUIDv7 ids, `Issue`, with a description | 50000 | 3847 / 3847 | 1226.3 / 1205.7 (-1.7%) | 1021.2 / 1019.8 (-0.1%) | -0.1% | 1483 / 1531 (+3.2%) |
| sequential ids, `Issue`, short fields | 50000 | 802 / 727 | 260.3 / 236.7 (-9.1%) | 134.1 / 133.2 (-0.7%) | -0.7% | 757 / 784 (+3.5%) |
| UUIDv4 ids, 4 models, short fields | 50000 | 878 / 823 | 285.4 / 268.1 (-6.1%) | 168.6 / 166.7 (-1.1%) | -1.2% | 809 / 814 (+0.7%) |
| UUIDv4 ids, `Issue`, no fields | 50000 | 293 / 250 | 95.7 / 81.5 (-14.8%) | 55.3 / 54.7 (-1.0%) | -1.1% | 235 / 241 (+2.5%) |
| UUIDv7 ids, `Issue`, no fields | 50000 | 293 / 227 | 95.7 / 73.9 (-22.8%) | 46.4 / 44.9 (-3.2%) | -3.1% | 229 / 229 (+0.1%) |
| UUIDv4 ids, `Issue`, short fields, 1,000 rows | 1000 | 18 / 17 | 281.6 / 268.9 (-4.5%) | 169.9 / 168.4 (-0.9%) | -0.9% | 746 / 754 (+1.0%) |

- **raw**: data block bytes before LZ4. **stored**: data block bytes after LZ4. **file**: the whole segment (for v7, the v8 file with the data blocks and their footer entries replaced).
- **decode**: CRC32, LZ4 and decoding every block into owned rows. The v8 decoder also checks that keys strictly ascend, which the v7 decoder did not.

## Reading

- **Stored bytes fall by 0.1% to 1.1% on rows with fields**, and by 3.2% at most (rows without fields under time-ordered ids); whole files by 0.1% to 1.2% and 3.1%. LZ4 already removed most of what a repeated model name and a shared id prefix cost in v7.
- **Raw block bytes fall by 5% to 9% for rows with short fields** and by 1% to 2% with a description: 13 to 24 bytes per row. Of those, 11 are the two `u32` lengths and the model name of a v7 key (49 bytes for `Issue` and a UUID) becoming two varint bytes; the rest is the id prefix shared with the previous key, which by that difference is about 3 bytes for random UUIDs at 50,000 rows of one model, 11 for time-ordered UUIDs and 13 for sequential ids.
- **Blocks hold more rows**: 5% to 10% fewer blocks for rows with short fields (15% to 23% without fields, none with a description, where a block holds 13 rows either way). Fewer blocks are fewer footer entries, each with two whole keys, and more rows per range read.
- **Decoding costs 0% to 4% more per row** (0 to 48 ns). Two more runs of the same code gave the same sizes and decode differences between 0.0% and +3.9%, each corpus within 1.5 percentage points of the table.

With LZ4 on, the format change is worth little in stored bytes. It costs little to decode, and it matters most where keys dominate a row (tombstones, join rows) and where ids are time-ordered or sequential.
