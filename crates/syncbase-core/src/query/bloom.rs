//! 256-bit, 8-lane split-block Bloom filter over segment `RowKey`s, modeled on
//! Postindex's `key_filter.rs` (and the Parquet split-block Bloom filter).
//!
//! Every key maps to exactly one 256-bit block (eight `u32` lanes) and sets one
//! bit per lane, so a probe touches a single contiguous 32-byte block. At
//! [`FILTER_BITS_PER_KEY`] = 40 the expected false-positive rate is about 2^-16
//! (block-load variance included); there are never false negatives.
//!
//! The hash is a self-contained seeded 64-bit SplitMix64-style mix (not
//! `std`'s unspecified `DefaultHasher`), so encoded filters stay valid across
//! platforms, targets (wasm32, native), and compiler versions.

use serde::{Deserialize, Serialize};

use crate::codec::{BinReader, BinWriter};
use crate::error::{Error, Result};
use crate::value::RowKey;

/// Bits budgeted per inserted key.
pub const FILTER_BITS_PER_KEY: usize = 40;
/// `u32` lanes per block (8 × 32 = 256 bits).
pub const BLOCK_LANES: usize = 8;
const BLOCK_BITS: usize = BLOCK_LANES * 32;
/// Upper bound on encoded blocks (2^24 blocks = 512 MiB), rejecting corrupt sizes.
const MAX_BLOCKS: usize = 1 << 24;
/// Default hash seed written by `SegmentBuilder`.
pub const DEFAULT_SEED: u64 = 0x5342_4b42_4c4f_4f4d; // "SBKBLOOM"

/// Per-lane odd multipliers selecting one bit in each lane (Parquet SBBF salts).
const SALT: [u32; BLOCK_LANES] = [
    0x47b6_137b,
    0x4497_4d91,
    0x8824_ad5b,
    0xa2b7_289d,
    0x7054_95c7,
    0x2df1_424b,
    0x9efc_4947,
    0x5c6b_fb31,
];

#[inline]
fn splitmix64(mut z: u64) -> u64 {
    z = z.wrapping_add(0x9e37_79b9_7f4a_7c15);
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

/// Seeded, deterministic 64-bit hash of a byte string (8-byte LE chunks folded
/// through SplitMix64, zero-padded tail, length mixed in).
fn hash_bytes(seed: u64, bytes: &[u8]) -> u64 {
    let mut h = splitmix64(seed ^ (bytes.len() as u64).wrapping_mul(0xff51_afd7_ed55_8ccd));
    let (chunks, tail) = bytes.as_chunks::<8>();
    for chunk in chunks {
        h = splitmix64(h ^ u64::from_le_bytes(*chunk));
    }
    if !tail.is_empty() {
        let mut word = [0u8; 8];
        word[..tail.len()].copy_from_slice(tail);
        h = splitmix64(h ^ u64::from_le_bytes(word) ^ 0x8000_0000_0000_0000);
    }
    splitmix64(h)
}

/// Unambiguous key bytes: `u32 len(model) || model || id` (built on the
/// stack when short: every point read probes a filter per segment).
fn row_key_hash(seed: u64, model: &str, id: &str) -> u64 {
    let len = 4 + model.len() + id.len();
    let mut stack = [0u8; 128];
    let mut heap = Vec::new();
    let buf: &mut [u8] = if len <= stack.len() {
        &mut stack[..len]
    } else {
        heap.resize(len, 0);
        &mut heap
    };
    buf[..4].copy_from_slice(&(model.len() as u32).to_le_bytes());
    buf[4..4 + model.len()].copy_from_slice(model.as_bytes());
    buf[4 + model.len()..].copy_from_slice(id.as_bytes());
    hash_bytes(seed, buf)
}

/// Immutable split-block Bloom filter over `RowKey`s.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct KeyBloomFilter {
    seed: u64,
    /// `num_blocks * BLOCK_LANES` lanes, block-major.
    lanes: Vec<u32>,
}

impl KeyBloomFilter {
    /// Size a filter for `expected_keys` keys at [`FILTER_BITS_PER_KEY`].
    pub fn with_capacity(expected_keys: usize, seed: u64) -> Self {
        let blocks = if expected_keys == 0 {
            0
        } else {
            expected_keys
                .saturating_mul(FILTER_BITS_PER_KEY)
                .div_ceil(BLOCK_BITS)
                .clamp(1, MAX_BLOCKS)
        };
        Self {
            seed,
            lanes: vec![0; blocks * BLOCK_LANES],
        }
    }

    /// Build a filter containing every key of `keys` (exact-size iterator).
    pub fn from_keys<'a, I>(keys: I) -> Self
    where
        I: ExactSizeIterator<Item = &'a RowKey>,
    {
        let mut filter = Self::with_capacity(keys.len(), DEFAULT_SEED);
        for key in keys {
            filter.insert(key);
        }
        filter
    }

    pub fn num_blocks(&self) -> usize {
        self.lanes.len() / BLOCK_LANES
    }

    pub fn seed(&self) -> u64 {
        self.seed
    }

    /// Encoded size in bytes for a filter sized for `expected_keys` keys.
    pub fn encoded_len_for(expected_keys: usize) -> usize {
        let blocks = if expected_keys == 0 {
            0
        } else {
            expected_keys
                .saturating_mul(FILTER_BITS_PER_KEY)
                .div_ceil(BLOCK_BITS)
                .clamp(1, MAX_BLOCKS)
        };
        12 + blocks * BLOCK_LANES * 4
    }

    /// Encoded size in bytes.
    pub fn byte_len(&self) -> usize {
        12 + self.lanes.len() * 4
    }

    /// `(block index, per-lane probe word)` for `hash`.
    #[inline]
    fn locate(&self, hash: u64) -> (usize, u32) {
        let blocks = self.num_blocks() as u64;
        // Multiply-shift range reduction of the high 32 bits onto `[0, blocks)`.
        let block = (((hash >> 32) * blocks) >> 32) as usize;
        (block * BLOCK_LANES, hash as u32)
    }

    /// A filter over keys given by their [`Self::key_hash`] (with the
    /// default seed), for writers that see keys one at a time.
    pub fn from_hashes(hashes: &[u64]) -> Self {
        let mut filter = Self::with_capacity(hashes.len(), DEFAULT_SEED);
        for &h in hashes {
            filter.insert_hash(h);
        }
        filter
    }

    /// Hash of `key` under the default seed ([`Self::from_hashes`]).
    pub fn key_hash(key: &RowKey) -> u64 {
        row_key_hash(DEFAULT_SEED, &key.model, &key.id)
    }

    pub fn insert(&mut self, key: &RowKey) {
        self.insert_hash(row_key_hash(self.seed, &key.model, &key.id));
    }

    fn insert_hash(&mut self, hash: u64) {
        if self.lanes.is_empty() {
            *self = Self::with_capacity(1, self.seed);
        }
        let (base, x) = self.locate(hash);
        for (lane, salt) in SALT.iter().enumerate() {
            self.lanes[base + lane] |= 1u32 << (x.wrapping_mul(*salt) >> 27);
        }
    }

    /// `false` means `key` was definitely never inserted.
    pub fn may_contain(&self, key: &RowKey) -> bool {
        Self::probe_lanes(&self.lanes, self.seed, key)
    }

    /// [`Self::may_contain`] of the key `(model, id)`.
    pub fn may_contain_parts(&self, model: &str, id: &str) -> bool {
        Self::probe_hash(&self.lanes, row_key_hash(self.seed, model, id))
    }

    /// Probe a decoded filter's raw `lanes` and `seed` without rebuilding a
    /// `KeyBloomFilter` (used by WASM / FFI callers that cache footer JSON).
    pub fn probe_lanes(lanes: &[u32], seed: u64, key: &RowKey) -> bool {
        Self::probe_hash(lanes, row_key_hash(seed, &key.model, &key.id))
    }

    fn probe_hash(lanes: &[u32], hash: u64) -> bool {
        if lanes.len() < BLOCK_LANES || !lanes.len().is_multiple_of(BLOCK_LANES) {
            return false;
        }
        let blocks = (lanes.len() / BLOCK_LANES) as u64;
        let base = ((((hash >> 32) * blocks) >> 32) as usize) * BLOCK_LANES;
        let x = hash as u32;
        SALT.iter().enumerate().all(|(lane, salt)| {
            lanes[base + lane] & (1u32 << (x.wrapping_mul(*salt) >> 27)) != 0
        })
    }

    /// `u64 seed || u32 num_blocks || num_blocks * 8 × u32 lanes` (little endian).
    pub fn encode(&self, w: &mut BinWriter) {
        w.write_u64(self.seed);
        w.write_u32(self.num_blocks() as u32);
        for lane in &self.lanes {
            w.write_u32(*lane);
        }
    }

    pub fn encode_to_vec(&self) -> Vec<u8> {
        let mut w = BinWriter::with_capacity(self.byte_len());
        self.encode(&mut w);
        w.into_bytes()
    }

    /// Decode, rejecting block counts that exceed the remaining input or
    /// [`MAX_BLOCKS`] before allocating.
    pub fn decode(r: &mut BinReader<'_>) -> Result<Self> {
        let seed = r.read_u64()?;
        let blocks = r.read_u32()? as usize;
        let bytes = blocks
            .checked_mul(BLOCK_LANES * 4)
            .filter(|b| blocks <= MAX_BLOCKS && *b <= r.remaining())
            .ok_or_else(|| {
                Error::CorruptSegment(format!("key bloom filter claims {blocks} blocks"))
            })?;
        let mut lanes = Vec::with_capacity(bytes / 4);
        for _ in 0..blocks * BLOCK_LANES {
            lanes.push(r.read_u32()?);
        }
        Ok(Self { seed, lanes })
    }

    /// Decode a standalone buffer, requiring it to be consumed exactly.
    pub fn decode_from_slice(bytes: &[u8]) -> Result<Self> {
        let mut r = BinReader::new(bytes);
        let filter = Self::decode(&mut r)?;
        if r.remaining() != 0 {
            return Err(Error::CorruptSegment(format!(
                "{} trailing bytes after key bloom filter",
                r.remaining()
            )));
        }
        Ok(filter)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn keys(n: usize, prefix: &str) -> Vec<RowKey> {
        (0..n)
            .map(|i| {
                RowKey::new(
                    if i % 3 == 0 { "Team" } else { "Issue" },
                    format!("{prefix}-{i}"),
                )
            })
            .collect()
    }

    #[test]
    fn no_false_negatives_and_low_false_positive_rate() {
        let inserted = keys(20_000, "in");
        let filter = KeyBloomFilter::from_keys(inserted.iter());
        assert_eq!(
            filter.num_blocks(),
            (20_000 * FILTER_BITS_PER_KEY).div_ceil(BLOCK_BITS)
        );
        assert!(inserted.iter().all(|k| filter.may_contain(k)));

        let probes = keys(200_000, "out");
        let fp = probes.iter().filter(|k| filter.may_contain(k)).count();
        // Expected ~2^-16; allow generous slack but catch broken hashing.
        assert!(fp < 40, "false positives {fp} / 200000");
    }

    #[test]
    fn model_id_boundaries_are_unambiguous() {
        let filter = KeyBloomFilter::from_keys([RowKey::new("ab", "c")].iter());
        assert!(filter.may_contain(&RowKey::new("ab", "c")));
        assert_ne!(
            row_key_hash(DEFAULT_SEED, "ab", "c"),
            row_key_hash(DEFAULT_SEED, "a", "bc")
        );
    }

    #[test]
    fn empty_filter_rejects_everything_and_round_trips() {
        let empty = KeyBloomFilter::from_keys(std::iter::empty::<&RowKey>());
        assert_eq!(empty.num_blocks(), 0);
        assert!(!empty.may_contain(&RowKey::new("A", "1")));
        let decoded = KeyBloomFilter::decode_from_slice(&empty.encode_to_vec()).unwrap();
        assert_eq!(decoded, empty);
    }

    #[test]
    fn encode_decode_round_trip_and_corrupt_inputs() {
        let ks = keys(500, "k");
        let filter = KeyBloomFilter::from_keys(ks.iter());
        let bytes = filter.encode_to_vec();
        assert_eq!(bytes.len(), filter.byte_len());
        let decoded = KeyBloomFilter::decode_from_slice(&bytes).unwrap();
        assert_eq!(decoded, filter);
        assert!(ks.iter().all(|k| decoded.may_contain(k)));

        // Truncation anywhere fails cleanly.
        for cut in [0, 4, 11, 12, bytes.len() - 1] {
            assert!(
                KeyBloomFilter::decode_from_slice(&bytes[..cut]).is_err(),
                "cut {cut}"
            );
        }
        // Absurd block counts are rejected before allocating.
        let mut huge = bytes.clone();
        huge[8..12].copy_from_slice(&u32::MAX.to_le_bytes());
        assert!(KeyBloomFilter::decode_from_slice(&huge).is_err());
        // Trailing garbage is rejected.
        let mut trailing = bytes;
        trailing.push(0);
        assert!(KeyBloomFilter::decode_from_slice(&trailing).is_err());
    }

    #[test]
    fn hash_is_stable_across_builds() {
        // Pin the persisted hash so encoded segments never silently change meaning.
        assert_eq!(
            row_key_hash(DEFAULT_SEED, "Issue", "iss-1"),
            0xfdf6_1659_f9d1_b4c1
        );
        assert_eq!(hash_bytes(0, b"syncbase"), 0xe692_5a86_d9b6_4c63);
        let a = hash_bytes(1, b"");
        let b = hash_bytes(1, b"\0");
        let c = hash_bytes(2, b"");
        assert!(a != b && a != c && b != c);
    }
}
