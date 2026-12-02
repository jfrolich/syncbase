//! Scalar primitives of the `SBIDX001` format: LEB128 varints, LSB-first
//! bitpacking, and the monotone one-byte field-length quantization.

use crate::error::{Error, Result};

pub(crate) fn corrupt(reason: impl std::fmt::Display) -> Error {
    Error::CorruptSegment(format!("corrupt index: {reason}"))
}

// ---------------------------------------------------------------------------
// Varints
// ---------------------------------------------------------------------------

/// Append `v` as an unsigned LEB128 varint (1 to 10 bytes).
pub(crate) fn write_varint(out: &mut Vec<u8>, mut v: u64) {
    while v >= 0x80 {
        out.push((v as u8) | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

/// Encoded size of `v` as a varint.
pub(crate) fn varint_len(v: u64) -> usize {
    let bits = 64 - v.leading_zeros() as usize;
    bits.div_ceil(7).max(1)
}

/// Cursor over untrusted index bytes. Every read is bounds-checked.
pub(crate) struct ByteReader<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> ByteReader<'a> {
    pub(crate) fn new(buf: &'a [u8]) -> Self {
        Self { buf, pos: 0 }
    }

    pub(crate) fn pos(&self) -> usize {
        self.pos
    }

    pub(crate) fn remaining(&self) -> usize {
        self.buf.len() - self.pos
    }

    pub(crate) fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        if n > self.remaining() {
            return Err(Error::UnexpectedEof("index bytes"));
        }
        let s = &self.buf[self.pos..self.pos + n];
        self.pos += n;
        Ok(s)
    }

    pub(crate) fn u8(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }

    /// Read an unsigned LEB128 varint, rejecting encodings longer than 10
    /// bytes or overflowing 64 bits.
    pub(crate) fn varint(&mut self) -> Result<u64> {
        let mut v: u64 = 0;
        for i in 0..10 {
            let b = self.u8()?;
            let low = u64::from(b & 0x7f);
            if i == 9 && b > 1 {
                return Err(corrupt("varint overflows u64"));
            }
            v |= low << (7 * i);
            if b & 0x80 == 0 {
                return Ok(v);
            }
        }
        Err(corrupt("varint longer than 10 bytes"))
    }

    /// Read a varint that must fit in `u32`.
    pub(crate) fn varint_u32(&mut self) -> Result<u32> {
        u32::try_from(self.varint()?).map_err(|_| corrupt("varint exceeds u32"))
    }

    /// Read a varint used as a length or count, bounded by the bytes left so
    /// callers never allocate from an untrusted prefix.
    pub(crate) fn varint_len(&mut self, min_elem_bytes: usize) -> Result<usize> {
        let n = self.varint()?;
        let n = usize::try_from(n).map_err(|_| corrupt("length exceeds usize"))?;
        if n.saturating_mul(min_elem_bytes) > self.remaining() {
            return Err(Error::UnexpectedEof("index length prefix"));
        }
        Ok(n)
    }
}

// ---------------------------------------------------------------------------
// Bitpacking
// ---------------------------------------------------------------------------

/// Bits needed to represent `v` (0 for 0).
pub(crate) fn bit_width(v: u64) -> u8 {
    (64 - v.leading_zeros()) as u8
}

/// Bytes taken by `n` values packed at `width` bits.
pub(crate) fn packed_len(n: usize, width: u8) -> usize {
    (n * width as usize).div_ceil(8)
}

/// Append `values` packed LSB-first at `width` bits each. Every value must
/// fit in `width` bits; the final byte is zero-padded.
pub(crate) fn pack(out: &mut Vec<u8>, values: &[u64], width: u8) {
    debug_assert!(width <= 64);
    if width == 0 {
        return;
    }
    let mut acc: u128 = 0;
    let mut nbits: u32 = 0;
    for &v in values {
        debug_assert!(width == 64 || v >> width == 0);
        acc |= u128::from(v) << nbits;
        nbits += u32::from(width);
        while nbits >= 8 {
            out.push(acc as u8);
            acc >>= 8;
            nbits -= 8;
        }
    }
    if nbits > 0 {
        out.push(acc as u8);
    }
}

/// Unpack `n` values of `width` bits from exactly `packed_len(n, width)`
/// bytes. Rejects non-zero padding bits so every packed run has one encoding.
pub(crate) fn unpack(bytes: &[u8], n: usize, width: u8, out: &mut Vec<u64>) -> Result<()> {
    if width > 64 {
        return Err(corrupt(format!("bit width {width} exceeds 64")));
    }
    if bytes.len() != packed_len(n, width) {
        return Err(corrupt("packed run length mismatch"));
    }
    if width == 0 {
        out.extend(std::iter::repeat_n(0, n));
        return Ok(());
    }
    let mask: u128 = (1u128 << width) - 1;
    let mut acc: u128 = 0;
    let mut nbits: u32 = 0;
    let mut it = bytes.iter();
    for _ in 0..n {
        while nbits < u32::from(width) {
            // Length was checked above, so the iterator cannot run dry.
            let b = *it.next().ok_or(Error::UnexpectedEof("packed run"))?;
            acc |= u128::from(b) << nbits;
            nbits += 8;
        }
        out.push((acc & mask) as u64);
        acc >>= width;
        nbits -= u32::from(width);
    }
    if acc != 0 {
        return Err(corrupt("non-zero bitpacking padding"));
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Field-length quantization (Lucene `SmallFloat.intToByte4`)
// ---------------------------------------------------------------------------

/// Lengths below this are stored exactly.
const NUM_FREE_VALUES: u32 = 255 - long_to_int4(i32::MAX as u64);

const fn long_to_int4(i: u64) -> u32 {
    let num_bits = 64 - i.leading_zeros();
    if num_bits < 4 {
        i as u32
    } else {
        let shift = num_bits - 4;
        let mut encoded = (i >> shift) as u32;
        encoded &= 0x07; // the implicit leading one
        encoded |= (shift + 1) << 3;
        encoded
    }
}

const fn int4_to_long(i: u32) -> u64 {
    let bits = (i & 0x07) as u64;
    let shift = (i >> 3) as i32 - 1;
    if shift == -1 {
        bits
    } else {
        (bits | 0x08) << shift
    }
}

/// Quantize a field length (in tokens) to one byte: exact below 24, then four
/// significant bits. Monotone (`a <= b` implies `encode(a) <= encode(b)`)
/// and `decode_field_len(encode_field_len(n)) <= n`. Lengths above
/// `i32::MAX` saturate.
pub fn encode_field_len(len: u32) -> u8 {
    let i = len.min(i32::MAX as u32);
    if i < NUM_FREE_VALUES {
        i as u8
    } else {
        (NUM_FREE_VALUES + long_to_int4(u64::from(i - NUM_FREE_VALUES))) as u8
    }
}

/// Smallest length that quantizes to `code`, the inverse used for scoring.
pub fn decode_field_len(code: u8) -> u32 {
    let i = u32::from(code);
    if i < NUM_FREE_VALUES {
        i
    } else {
        (u64::from(NUM_FREE_VALUES) + int4_to_long(i - NUM_FREE_VALUES)) as u32
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn varint_round_trips_and_rejects_overlong() {
        for v in [0, 1, 127, 128, 300, u32::MAX as u64, u64::MAX - 1, u64::MAX] {
            let mut out = Vec::new();
            write_varint(&mut out, v);
            assert_eq!(out.len(), varint_len(v));
            let mut r = ByteReader::new(&out);
            assert_eq!(r.varint().unwrap(), v);
            assert_eq!(r.remaining(), 0);
        }
        let overlong = [0xffu8; 11];
        assert!(ByteReader::new(&overlong).varint().is_err());
        let overflow = [0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x02];
        assert!(ByteReader::new(&overflow).varint().is_err());
    }

    #[test]
    fn pack_round_trips_every_width() {
        for width in 0..=64u8 {
            let max = if width == 64 {
                u64::MAX
            } else {
                (1u64 << width).wrapping_sub(1)
            };
            let values: Vec<u64> = (0..37u64)
                .map(|i| (max.wrapping_mul(i + 1) / 37) & max)
                .collect();
            let mut out = Vec::new();
            pack(&mut out, &values, width);
            assert_eq!(out.len(), packed_len(values.len(), width));
            let mut back = Vec::new();
            unpack(&out, values.len(), width, &mut back).unwrap();
            assert_eq!(back, values, "width {width}");
        }
    }

    #[test]
    fn unpack_rejects_dirty_padding() {
        let mut out = Vec::new();
        pack(&mut out, &[1, 2, 3], 3);
        *out.last_mut().unwrap() |= 0x80;
        assert!(unpack(&out, 3, 3, &mut Vec::new()).is_err());
    }

    #[test]
    fn field_len_quantization_is_monotone_and_lower_bound() {
        assert_eq!(NUM_FREE_VALUES, 24);
        let mut prev = 0u8;
        let mut probe: Vec<u32> = (0..100_000).collect();
        probe.extend((0..32).map(|s| 1u32 << s));
        probe.extend((1..32).map(|s| (1u32 << s) - 1));
        probe.extend([i32::MAX as u32, i32::MAX as u32 + 1, u32::MAX]);
        probe.sort_unstable();
        for n in probe {
            let code = encode_field_len(n);
            assert!(code >= prev, "not monotone at {n}");
            prev = code;
            assert!(decode_field_len(code) <= n, "decode overshoots at {n}");
            assert_eq!(encode_field_len(decode_field_len(code)), code);
        }
        for n in 0..24 {
            assert_eq!(decode_field_len(encode_field_len(n)), n);
        }
        assert_eq!(encode_field_len(u32::MAX), 255);
    }
}
