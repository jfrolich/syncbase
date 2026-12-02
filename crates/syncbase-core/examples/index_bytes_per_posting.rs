//! Measure `SBIDX001` bytes per posting (RFC 0003 section 6.2).
//!
//! ```text
//! cargo run --release -p syncbase-core --example index_bytes_per_posting
//! ```
//!
//! Corpora are generated from a fixed seed, so the numbers are reproducible.
//! Each one is written as a single index file with the default 32 KB blocks;
//! the size includes keys, frame tables, footer and trailer.

use std::collections::{BTreeMap, HashSet};

use syncbase_core::index::{
    IndexBytes, IndexFileBuilder, IndexReader, IndexSource, Posting, INDEX_TRAILER_LEN,
};
use syncbase_core::PostingKey;

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        // splitmix64
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }

    fn unit(&mut self) -> f64 {
        (self.next() >> 11) as f64 / (1u64 << 53) as f64
    }
}

/// Distinct pseudo-words, shorter for more frequent ranks.
fn vocabulary(rng: &mut Rng, n: usize) -> Vec<String> {
    let mut seen = HashSet::new();
    let mut out = Vec::with_capacity(n);
    while out.len() < n {
        let rank = out.len() as f64;
        let len = 2 + (rank + 1.0).log2() as usize / 2 + rng.below(4) as usize;
        let w: String = (0..len)
            .map(|_| (b'a' + rng.below(26) as u8) as char)
            .collect();
        if seen.insert(w.clone()) {
            out.push(w);
        }
    }
    out
}

struct Measured {
    name: String,
    postings: u64,
    lists: usize,
    bytes: usize,
    blocks: usize,
    compressed_blocks: usize,
    footer_bytes: usize,
}

impl Measured {
    fn print(&self) {
        println!(
            "{:<58} {:>10} postings {:>8} lists {:>11} bytes {:>6.3} B/posting  ({} blocks, {} LZ4, footer {} B/block)",
            self.name,
            self.postings,
            self.lists,
            self.bytes,
            self.bytes as f64 / self.postings as f64,
            self.blocks,
            self.compressed_blocks,
            self.footer_bytes / self.blocks
        );
    }
}

fn measure(name: &str, lists: &BTreeMap<PostingKey, Vec<Posting>>) -> Measured {
    let mut b = IndexFileBuilder::new("m", 0);
    let mut postings = 0u64;
    for (k, ps) in lists {
        postings += ps.len() as u64;
        b.add_list(k, ps.iter().cloned()).expect("sorted input");
    }
    let (bytes, _) = b.finish().expect("non-empty");
    let file = IndexBytes::open(&bytes).expect("valid file");
    assert_eq!(file.read_all().expect("decodes").len(), lists.len());
    let blocks = file.footer().blocks.len();
    let compressed_blocks = file.footer().blocks.iter().filter(|b| b.compressed).count();
    let trailer = IndexReader::decode_trailer(&bytes[bytes.len() - INDEX_TRAILER_LEN..])
        .expect("valid trailer");
    Measured {
        footer_bytes: trailer.footer_len as usize,
        name: name.to_string(),
        postings,
        lists: lists.len(),
        bytes: bytes.len(),
        blocks,
        compressed_blocks,
    }
}

fn main() {
    let mut rng = Rng(0x5b1d_0003);

    // (a) Zipfian full text: 20k documents of 20 to 200 tokens over a 100k
    // word vocabulary with exponent 1.07.
    let vocab = vocabulary(&mut rng, 100_000);
    let weights: Vec<f64> = (1..=vocab.len())
        .map(|r| 1.0 / (r as f64).powf(1.07))
        .collect();
    let total: f64 = weights.iter().sum();
    let mut cdf = Vec::with_capacity(weights.len());
    let mut acc = 0.0;
    for w in &weights {
        acc += w / total;
        cdf.push(acc);
    }
    let docs = 20_000u64;
    let mut ft: BTreeMap<PostingKey, Vec<Posting>> = BTreeMap::new();
    let mut tokens_total = 0u64;
    for doc in 0..docs {
        let len = 20 + rng.below(181) as u32;
        tokens_total += u64::from(len);
        let mut tf: BTreeMap<usize, u32> = BTreeMap::new();
        for _ in 0..len {
            let u = rng.unit();
            let rank = cdf.partition_point(|&c| c < u).min(vocab.len() - 1);
            *tf.entry(rank).or_default() += 1;
        }
        for (rank, n) in tf {
            ft.entry(PostingKey::index(
                "Issue",
                "__ft:description",
                vocab[rank].as_str(),
            ))
            .or_default()
            .push(Posting::full_text(doc, n, len));
        }
    }
    println!("Zipfian corpus: {docs} documents, {tokens_total} tokens\n");
    let a = measure("(a) full text, Zipf s=1.07, 100k vocabulary", &ft);
    a.print();
    let long: BTreeMap<_, _> = ft
        .iter()
        .filter(|(_, ps)| ps.len() >= 128)
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    measure("    of which lists with >= 128 postings", &long).print();
    let short: BTreeMap<_, _> = ft
        .iter()
        .filter(|(_, ps)| ps.len() < 128)
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    measure("    of which lists with < 128 postings", &short).print();
    println!();

    // (b) payload-free lists over 1M documents.
    let n = 1_000_000u64;
    let one = |index: &str, value: String, ids: Vec<u64>| -> (PostingKey, Vec<Posting>) {
        (
            PostingKey::index("Issue", index, value),
            ids.into_iter().map(Posting::plain).collect(),
        )
    };
    let mut by_value = |name: &str, index: &str, cardinality: u64, skew: bool| {
        let mut lists: BTreeMap<u64, Vec<u64>> = BTreeMap::new();
        for d in 0..n {
            let v = if skew {
                let u = rng.unit();
                ((cardinality as f64).powf(u) - 1.0) as u64
            } else {
                rng.below(cardinality)
            };
            lists.entry(v).or_default().push(d);
        }
        let m: BTreeMap<_, _> = lists
            .into_iter()
            .map(|(v, ids)| one(index, format!("{v:08x}"), ids))
            .collect();
        measure(name, &m)
    };
    by_value(
        "(b) equality, 50 values (teamId), uniform",
        "teamId",
        50,
        false,
    )
    .print();
    by_value(
        "(b) equality, 10k values (assigneeId), log-skewed",
        "assigneeId",
        10_000,
        true,
    )
    .print();
    by_value("(b) __sg, 1000 sync groups, uniform", "__sg", 1000, false).print();
    by_value(
        "(b) __ord, unique value per document",
        "__ord:createdAt",
        n * 1000,
        false,
    )
    .print();
    // Delete list: 5% of ids superseded, half of them in runs.
    let mut del = Vec::new();
    let mut d = 0u64;
    while d < n {
        if rng.below(40) == 0 {
            let run = 1 + rng.below(20);
            del.extend(d..(d + run).min(n));
            d += run;
        }
        d += 1 + rng.below(30);
    }
    measure(
        "(b) __del, about 5% of 1M ids",
        &[one("__del", String::new(), del)].into_iter().collect(),
    )
    .print();
    // Dense list: every document (public rows in __sg).
    measure(
        "(b) __sg public list, every document",
        &[one("__sg", String::new(), (0..n).collect())]
            .into_iter()
            .collect(),
    )
    .print();
    println!();

    // (c) __doc table with UUID-shaped row ids.
    let docs_table: Vec<Posting> = (0..200_000u64)
        .map(|d| {
            let (x, y) = (rng.next(), rng.next());
            Posting::row(
                d,
                format!(
                    "{:08x}-{:04x}-4{:03x}-{:04x}-{:012x}",
                    x >> 32,
                    x & 0xffff,
                    y & 0xfff,
                    (y >> 16) & 0xffff,
                    y >> 16 & 0xffff_ffff_ffff
                ),
            )
        })
        .collect();
    measure(
        "(c) __doc, 36-byte UUID row ids",
        &[(PostingKey::index("Issue", "__doc", ""), docs_table)]
            .into_iter()
            .collect(),
    )
    .print();
}
