use crate::error::{Error, Result};

/// Upper bound on a single length-prefixed byte string, guarding decoders
/// against corrupt or hostile huge length prefixes.
pub const MAX_BYTES_LEN: usize = 64 * 1024 * 1024;

/// Minimal deterministic binary writer for immutable segment blocks and footers.
pub struct BinWriter {
    buf: Vec<u8>,
}

impl BinWriter {
    pub fn new() -> Self {
        Self { buf: Vec::new() }
    }

    pub fn with_capacity(cap: usize) -> Self {
        Self {
            buf: Vec::with_capacity(cap),
        }
    }

    pub fn into_bytes(self) -> Vec<u8> {
        self.buf
    }

    /// The bytes written so far.
    pub fn as_slice(&self) -> &[u8] {
        &self.buf
    }

    /// Forget what was written, keeping the allocation (a scratch writer).
    pub fn clear(&mut self) {
        self.buf.clear();
    }

    pub fn len(&self) -> usize {
        self.buf.len()
    }

    pub fn is_empty(&self) -> bool {
        self.buf.is_empty()
    }

    pub fn write_u8(&mut self, v: u8) {
        self.buf.push(v);
    }

    pub fn write_bool(&mut self, v: bool) {
        self.buf.push(u8::from(v));
    }

    pub fn write_u16(&mut self, v: u16) {
        self.buf.extend_from_slice(&v.to_le_bytes());
    }

    pub fn write_u32(&mut self, v: u32) {
        self.buf.extend_from_slice(&v.to_le_bytes());
    }

    pub fn write_u64(&mut self, v: u64) {
        self.buf.extend_from_slice(&v.to_le_bytes());
    }

    pub fn write_i64(&mut self, v: i64) {
        self.buf.extend_from_slice(&v.to_le_bytes());
    }

    pub fn write_f64(&mut self, v: f64) {
        self.buf.extend_from_slice(&v.to_le_bytes());
    }

    pub fn write_raw(&mut self, bytes: &[u8]) {
        self.buf.extend_from_slice(bytes);
    }

    pub fn write_bytes(&mut self, bytes: &[u8]) {
        self.write_u32(bytes.len() as u32);
        self.buf.extend_from_slice(bytes);
    }

    pub fn write_str(&mut self, s: &str) {
        self.write_bytes(s.as_bytes());
    }

    /// Unsigned LEB128 varint (1 to 10 bytes).
    pub fn write_varint(&mut self, mut v: u64) {
        while v >= 0x80 {
            self.buf.push((v as u8) | 0x80);
            v >>= 7;
        }
        self.buf.push(v as u8);
    }
}

impl Default for BinWriter {
    fn default() -> Self {
        Self::new()
    }
}

/// Minimal deterministic binary reader matching `BinWriter`.
#[derive(Clone)]
pub struct BinReader<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> BinReader<'a> {
    pub fn new(buf: &'a [u8]) -> Self {
        Self { buf, pos: 0 }
    }

    pub fn remaining(&self) -> usize {
        self.buf.len().saturating_sub(self.pos)
    }

    fn take(&mut self, n: usize, ctx: &'static str) -> Result<&'a [u8]> {
        if self.pos.saturating_add(n) > self.buf.len() {
            return Err(Error::UnexpectedEof(ctx));
        }
        let slice = &self.buf[self.pos..self.pos + n];
        self.pos += n;
        Ok(slice)
    }

    /// The next `n` bytes, borrowed (nothing is allocated, so `n` may come
    /// from untrusted input).
    pub fn read_raw(&mut self, n: usize, ctx: &'static str) -> Result<&'a [u8]> {
        self.take(n, ctx)
    }

    pub fn read_u8(&mut self) -> Result<u8> {
        Ok(self.take(1, "u8")?[0])
    }

    pub fn read_bool(&mut self) -> Result<bool> {
        match self.read_u8()? {
            0 => Ok(false),
            1 => Ok(true),
            tag => Err(Error::InvalidTag {
                context: "bool",
                tag,
            }),
        }
    }

    pub fn read_u16(&mut self) -> Result<u16> {
        let b = self.take(2, "u16")?;
        Ok(u16::from_le_bytes([b[0], b[1]]))
    }

    pub fn read_u32(&mut self) -> Result<u32> {
        let b = self.take(4, "u32")?;
        Ok(u32::from_le_bytes([b[0], b[1], b[2], b[3]]))
    }

    pub fn read_u64(&mut self) -> Result<u64> {
        let b = self.take(8, "u64")?;
        Ok(u64::from_le_bytes([
            b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7],
        ]))
    }

    pub fn read_i64(&mut self) -> Result<i64> {
        let b = self.take(8, "i64")?;
        Ok(i64::from_le_bytes([
            b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7],
        ]))
    }

    pub fn read_f64(&mut self) -> Result<f64> {
        let b = self.take(8, "f64")?;
        Ok(f64::from_le_bytes([
            b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7],
        ]))
    }

    pub fn read_bytes(&mut self) -> Result<Vec<u8>> {
        let len = self.read_u32()? as usize;
        if len > MAX_BYTES_LEN {
            return Err(Error::CorruptSegment(format!(
                "byte string length {len} exceeds {MAX_BYTES_LEN}"
            )));
        }
        Ok(self.take(len, "bytes")?.to_vec())
    }

    /// Read a `u32` element count and validate it against the remaining input,
    /// assuming every element occupies at least `min_elem_bytes` (>= 1) bytes.
    /// Returns `(count, safe_capacity)` so callers never pre-allocate from an
    /// untrusted length prefix.
    pub fn read_count(&mut self, min_elem_bytes: usize, ctx: &'static str) -> Result<(usize, usize)> {
        let count = self.read_u32()? as usize;
        let min = min_elem_bytes.max(1);
        if count > self.remaining() || count.saturating_mul(min) > self.remaining() {
            return Err(Error::UnexpectedEof(ctx));
        }
        Ok((count, count.min(self.remaining() / min)))
    }

    /// Unsigned LEB128 varint written by [`BinWriter::write_varint`]; rejects
    /// encodings longer than 10 bytes or overflowing 64 bits.
    pub fn read_varint(&mut self) -> Result<u64> {
        let mut v = 0u64;
        for i in 0..10 {
            let b = self.read_u8()?;
            let bits = u64::from(b & 0x7f);
            if i == 9 && bits > 1 {
                return Err(Error::CorruptSegment("varint overflows u64".into()));
            }
            v |= bits << (7 * i);
            if b & 0x80 == 0 {
                return Ok(v);
            }
        }
        Err(Error::CorruptSegment("varint longer than 10 bytes".into()))
    }

    pub fn read_str(&mut self) -> Result<String> {
        let bytes = self.read_bytes()?;
        String::from_utf8(bytes)
            .map_err(|e| Error::CorruptSegment(format!("invalid utf-8 string: {e}")))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn read_bytes_rejects_huge_length_prefix() {
        let mut w = BinWriter::new();
        w.write_u32(u32::MAX);
        let bytes = w.into_bytes();
        assert!(BinReader::new(&bytes).read_bytes().is_err());
    }

    #[test]
    fn read_count_rejects_counts_larger_than_input() {
        let mut w = BinWriter::new();
        w.write_u32(1_000_000);
        w.write_u64(0);
        let bytes = w.into_bytes();
        assert!(matches!(
            BinReader::new(&bytes).read_count(1, "x"),
            Err(Error::UnexpectedEof(_))
        ));
        let mut w = BinWriter::new();
        w.write_u32(2);
        w.write_raw(&[0u8; 16]);
        let bytes = w.into_bytes();
        let (n, cap) = BinReader::new(&bytes).read_count(8, "x").unwrap();
        assert_eq!((n, cap), (2, 2));
    }
}
