//! Frames: up to [`FRAME_CAPACITY`] postings of one list, bitpacked.
//!
//! A frame body is self-contained given its header, so the merge can copy a
//! body byte for byte into another file. See the module docs of
//! [`crate::index`] for the exact layout.

use super::codec::{bit_width, corrupt, pack, packed_len, unpack, write_varint, ByteReader};
use crate::error::Result;
use crate::schema::FULL_TEXT_INDEX_PREFIX;

/// Most postings one frame holds.
pub const FRAME_CAPACITY: usize = 128;

/// Index name of the per-model delete list (`key` is empty).
pub const DELETE_INDEX: &str = "__del";
/// Index name of the per-model `docId -> row id` table (`key` is empty).
pub const DOC_INDEX: &str = "__doc";
/// Index name of the per-model sync-group lists (`key` is the group, empty for
/// public rows).
pub const SYNC_GROUP_INDEX: &str = "__sg";

/// What each posting of a list carries, decided by the list's index name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ListKind {
    /// Document ids only: equality, compound, `__ord:`, `__sg` and `__del`.
    Plain,
    /// `__ft:<field>`: term frequency and quantized field length.
    FullText,
    /// `__doc`: the row id of each document.
    DocTable,
}

impl ListKind {
    pub fn of(index_name: &str) -> Self {
        if index_name.starts_with(FULL_TEXT_INDEX_PREFIX) {
            ListKind::FullText
        } else if index_name == DOC_INDEX {
            ListKind::DocTable
        } else {
            ListKind::Plain
        }
    }
}

/// Per-posting payload. Its variant must match the list's [`ListKind`].
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Payload {
    None,
    /// `tf >= 1`; `len_code` is [`super::encode_field_len`] of the field
    /// length in tokens.
    FullText {
        tf: u32,
        len_code: u8,
    },
    /// Row id (the `RowKey::id`; the model is the posting key's model).
    Row(String),
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Posting {
    pub doc_id: u64,
    pub payload: Payload,
}

impl Posting {
    pub fn plain(doc_id: u64) -> Self {
        Self {
            doc_id,
            payload: Payload::None,
        }
    }

    /// A full-text posting; `field_len` is quantized here.
    pub fn full_text(doc_id: u64, tf: u32, field_len: u32) -> Self {
        Self {
            doc_id,
            payload: Payload::FullText {
                tf,
                len_code: super::encode_field_len(field_len),
            },
        }
    }

    pub fn row(doc_id: u64, row_id: impl Into<String>) -> Self {
        Self {
            doc_id,
            payload: Payload::Row(row_id.into()),
        }
    }

    pub(crate) fn matches(&self, kind: ListKind) -> bool {
        matches!(
            (kind, &self.payload),
            (ListKind::Plain, Payload::None)
                | (ListKind::FullText, Payload::FullText { .. })
                | (ListKind::DocTable, Payload::Row(_))
        )
    }
}

/// Upper bound on the BM25 contribution of a run of postings: the largest
/// term frequency and the smallest (quantized) field length in it. Scores
/// grow with `tf` and shrink with length, so scoring the bound pair bounds
/// every posting of the run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ScoreBound {
    pub max_tf: u32,
    pub min_len_code: u8,
}

impl ScoreBound {
    pub(crate) fn widen(self, other: ScoreBound) -> ScoreBound {
        ScoreBound {
            max_tf: self.max_tf.max(other.max_tf),
            min_len_code: self.min_len_code.min(other.min_len_code),
        }
    }
}

/// Frame header, stored in the block's frame table.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FrameHeader {
    /// 1 to 128.
    pub count: u8,
    pub first_doc: u64,
    pub last_doc: u64,
    /// Largest term frequency; 0 for lists that are not full-text.
    pub max_tf: u32,
    /// Smallest field-length code; 0 for lists that are not full-text.
    pub min_len_code: u8,
    pub body_len: u32,
}

impl FrameHeader {
    pub fn bound(&self) -> ScoreBound {
        ScoreBound {
            max_tf: self.max_tf,
            min_len_code: self.min_len_code,
        }
    }

    /// Append the header to a frame table. `prev_last` is the last docId of
    /// the previous frame of the same list in the same block, if any.
    pub(crate) fn encode(&self, kind: ListKind, prev_last: Option<u64>, out: &mut Vec<u8>) {
        out.push(self.count);
        match prev_last {
            Some(p) => write_varint(out, self.first_doc - p - 1),
            None => write_varint(out, self.first_doc),
        }
        write_varint(out, self.last_doc - self.first_doc);
        if kind == ListKind::FullText {
            write_varint(out, u64::from(self.max_tf - 1));
            out.push(self.min_len_code);
        }
        write_varint(out, u64::from(self.body_len));
    }

    pub(crate) fn decode(
        kind: ListKind,
        prev_last: Option<u64>,
        r: &mut ByteReader<'_>,
    ) -> Result<Self> {
        let count = r.u8()?;
        if count == 0 || count as usize > FRAME_CAPACITY {
            return Err(corrupt(format!("frame count {count}")));
        }
        let delta = r.varint()?;
        let first_doc = match prev_last {
            Some(p) => p
                .checked_add(delta)
                .and_then(|v| v.checked_add(1))
                .ok_or_else(|| corrupt("frame first docId overflows"))?,
            None => delta,
        };
        let span = r.varint()?;
        let last_doc = first_doc
            .checked_add(span)
            .ok_or_else(|| corrupt("frame last docId overflows"))?;
        // `count` strictly ascending ids need a span of at least count - 1,
        // and a single posting has no span.
        if span < u64::from(count) - 1 || (count == 1 && span != 0) {
            return Err(corrupt("frame docId span inconsistent with count"));
        }
        let (max_tf, min_len_code) = if kind == ListKind::FullText {
            let tf = r.varint_u32()?;
            let max_tf = tf
                .checked_add(1)
                .ok_or_else(|| corrupt("frame max tf overflows"))?;
            (max_tf, r.u8()?)
        } else {
            (0, 0)
        };
        let body_len = r.varint_u32()?;
        Ok(Self {
            count,
            first_doc,
            last_doc,
            max_tf,
            min_len_code,
            body_len,
        })
    }
}

/// Encode 1 to 128 postings with strictly ascending docIds and payloads that
/// match `kind` (the caller validates both).
pub(crate) fn encode_frame(kind: ListKind, postings: &[Posting]) -> (FrameHeader, Vec<u8>) {
    debug_assert!(!postings.is_empty() && postings.len() <= FRAME_CAPACITY);
    let n = postings.len();
    let first_doc = postings[0].doc_id;
    let last_doc = postings[n - 1].doc_id;
    let mut body = Vec::new();
    let mut bound = ScoreBound {
        max_tf: 0,
        min_len_code: 0,
    };
    if kind == ListKind::FullText {
        bound = ScoreBound {
            max_tf: 1,
            min_len_code: u8::MAX,
        };
        for p in postings {
            if let Payload::FullText { tf, len_code } = p.payload {
                bound = bound.widen(ScoreBound {
                    max_tf: tf,
                    min_len_code: len_code,
                });
            }
        }
    }
    if n > 1 {
        let gaps: Vec<u64> = postings
            .windows(2)
            .map(|w| w[1].doc_id - w[0].doc_id - 1)
            .collect();
        let width = gaps.iter().map(|&g| bit_width(g)).max().unwrap_or(0);
        body.push(width);
        pack(&mut body, &gaps, width);
        if kind == ListKind::FullText {
            let tfs: Vec<u64> = postings
                .iter()
                .map(|p| match p.payload {
                    Payload::FullText { tf, .. } => u64::from(tf - 1),
                    _ => 0,
                })
                .collect();
            let width = bit_width(u64::from(bound.max_tf - 1));
            body.push(width);
            pack(&mut body, &tfs, width);
            for p in postings {
                if let Payload::FullText { len_code, .. } = p.payload {
                    body.push(len_code);
                }
            }
        }
    }
    if kind == ListKind::DocTable {
        for p in postings {
            if let Payload::Row(id) = &p.payload {
                write_varint(&mut body, id.len() as u64);
                body.extend_from_slice(id.as_bytes());
            }
        }
    }
    let header = FrameHeader {
        count: n as u8,
        first_doc,
        last_doc,
        max_tf: bound.max_tf,
        min_len_code: bound.min_len_code,
        body_len: body.len() as u32,
    };
    (header, body)
}

/// Decode a frame body, checking it against its header: the docIds must be
/// strictly ascending from `first_doc` to `last_doc`, and the header's score
/// bound must be the exact maximum tf and minimum length code.
pub fn decode_frame(kind: ListKind, header: &FrameHeader, body: &[u8]) -> Result<Vec<Posting>> {
    let n = header.count as usize;
    if n == 0 || n > FRAME_CAPACITY {
        return Err(corrupt(format!("frame count {n}")));
    }
    if body.len() != header.body_len as usize {
        return Err(corrupt("frame body length mismatch"));
    }
    if kind == ListKind::FullText && header.max_tf == 0 {
        return Err(corrupt("full-text frame with max tf 0"));
    }
    let mut r = ByteReader::new(body);
    let mut docs = Vec::with_capacity(n);
    docs.push(header.first_doc);
    let mut tfs: Vec<u64> = Vec::new();
    let mut lens: &[u8] = &[];
    if n > 1 {
        let width = r.u8()?;
        let mut gaps = Vec::with_capacity(n - 1);
        if width > 64 {
            return Err(corrupt(format!("docId bit width {width}")));
        }
        unpack(r.take(packed_len(n - 1, width))?, n - 1, width, &mut gaps)?;
        let mut cur = header.first_doc;
        for g in gaps {
            cur = cur
                .checked_add(g)
                .and_then(|v| v.checked_add(1))
                .ok_or_else(|| corrupt("docId overflows"))?;
            docs.push(cur);
        }
        if kind == ListKind::FullText {
            let width = r.u8()?;
            if width > 32 {
                return Err(corrupt(format!("tf bit width {width}")));
            }
            tfs.reserve(n);
            unpack(r.take(packed_len(n, width))?, n, width, &mut tfs)?;
            lens = r.take(n)?;
        }
    } else if kind == ListKind::FullText {
        tfs.push(u64::from(header.max_tf - 1));
        lens = std::slice::from_ref(&header.min_len_code);
    }
    if *docs.last().unwrap_or(&0) != header.last_doc {
        return Err(corrupt("frame last docId mismatch"));
    }
    let mut out = Vec::with_capacity(n);
    match kind {
        ListKind::Plain => out.extend(docs.into_iter().map(Posting::plain)),
        ListKind::FullText => {
            let mut max_tf = 0u32;
            let mut min_len = u8::MAX;
            for ((doc_id, tf), &len_code) in docs.into_iter().zip(tfs).zip(lens) {
                let tf = u32::try_from(tf + 1).map_err(|_| corrupt("tf overflows"))?;
                max_tf = max_tf.max(tf);
                min_len = min_len.min(len_code);
                out.push(Posting {
                    doc_id,
                    payload: Payload::FullText { tf, len_code },
                });
            }
            if max_tf != header.max_tf || min_len != header.min_len_code {
                return Err(corrupt("frame score bound does not match its postings"));
            }
        }
        ListKind::DocTable => {
            for doc_id in docs {
                let len = r.varint_len(1)?;
                let id = std::str::from_utf8(r.take(len)?)
                    .map_err(|_| corrupt("row id is not utf-8"))?;
                out.push(Posting::row(doc_id, id));
            }
        }
    }
    if r.remaining() != 0 {
        return Err(corrupt("trailing bytes in frame body"));
    }
    Ok(out)
}

/// The row ids of the documents of a `__doc` frame that `want` accepts,
/// borrowed from the body, in docId order. The frame is checked as
/// [`decode_frame`] checks it (docId chain, lengths, no trailing bytes), but
/// only the row ids passed to `found` are validated as UTF-8, and nothing is
/// allocated per posting.
pub fn doc_table_rows<'b>(
    header: &FrameHeader,
    body: &'b [u8],
    mut want: impl FnMut(u64) -> bool,
    mut found: impl FnMut(u64, &'b str),
) -> Result<()> {
    let n = header.count as usize;
    if n == 0 || n > FRAME_CAPACITY {
        return Err(corrupt(format!("frame count {n}")));
    }
    if body.len() != header.body_len as usize {
        return Err(corrupt("frame body length mismatch"));
    }
    let mut r = ByteReader::new(body);
    let mut docs = [0u64; FRAME_CAPACITY];
    docs[0] = header.first_doc;
    if n > 1 {
        let width = r.u8()?;
        if width > 64 {
            return Err(corrupt(format!("docId bit width {width}")));
        }
        let mut gaps = Vec::with_capacity(n - 1);
        unpack(r.take(packed_len(n - 1, width))?, n - 1, width, &mut gaps)?;
        for (i, g) in gaps.into_iter().enumerate() {
            docs[i + 1] = docs[i]
                .checked_add(g)
                .and_then(|v| v.checked_add(1))
                .ok_or_else(|| corrupt("docId overflows"))?;
        }
    }
    if docs[n - 1] != header.last_doc {
        return Err(corrupt("frame last docId mismatch"));
    }
    for &doc in &docs[..n] {
        let len = r.varint_len(1)?;
        let bytes = r.take(len)?;
        if want(doc) {
            let id = std::str::from_utf8(bytes).map_err(|_| corrupt("row id is not utf-8"))?;
            found(doc, id);
        }
    }
    if r.remaining() != 0 {
        return Err(corrupt("trailing bytes in frame body"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn doc_table_rows_borrows_only_the_wanted_ids() {
        let postings: Vec<Posting> = (0..100u64)
            .map(|i| Posting::row(i * 3 + 5, format!("row-{i}")))
            .collect();
        let (h, body) = encode_frame(ListKind::DocTable, &postings);
        let mut got = Vec::new();
        doc_table_rows(&h, &body, |d| d % 2 == 0, |d, id| got.push((d, id.to_string()))).unwrap();
        let want: Vec<(u64, String)> = postings
            .iter()
            .filter(|p| p.doc_id % 2 == 0)
            .map(|p| match &p.payload {
                Payload::Row(id) => (p.doc_id, id.clone()),
                _ => unreachable!(),
            })
            .collect();
        assert_eq!(got, want);
        // Damaged bodies fail like `decode_frame`, wanted or not.
        for cut in [0, 1, body.len() - 1] {
            let mut h2 = h;
            h2.body_len = cut as u32;
            assert!(doc_table_rows(&h2, &body[..cut], |_| false, |_, _| {}).is_err());
            assert!(decode_frame(ListKind::DocTable, &h2, &body[..cut]).is_err());
        }
        let mut longer = body.clone();
        longer.push(0);
        let mut h3 = h;
        h3.body_len += 1;
        assert!(doc_table_rows(&h3, &longer, |_| false, |_, _| {}).is_err());
    }

    fn round_trip(kind: ListKind, postings: Vec<Posting>) {
        let (h, body) = encode_frame(kind, &postings);
        let mut table = Vec::new();
        h.encode(kind, None, &mut table);
        let h2 = FrameHeader::decode(kind, None, &mut ByteReader::new(&table)).unwrap();
        assert_eq!(h, h2);
        assert_eq!(decode_frame(kind, &h2, &body).unwrap(), postings);
    }

    #[test]
    fn frames_round_trip_for_each_kind() {
        round_trip(ListKind::Plain, vec![Posting::plain(7)]);
        round_trip(
            ListKind::Plain,
            (0..128).map(|i| Posting::plain(i * 3 + 1)).collect(),
        );
        round_trip(
            ListKind::Plain,
            vec![Posting::plain(0), Posting::plain(u64::MAX)],
        );
        round_trip(ListKind::FullText, vec![Posting::full_text(9, 4, 100)]);
        round_trip(
            ListKind::FullText,
            (0..100)
                .map(|i| Posting::full_text(i * 10, (i % 7 + 1) as u32, i as u32))
                .collect(),
        );
        round_trip(
            ListKind::FullText,
            vec![
                Posting::full_text(1, u32::MAX, 0),
                Posting::full_text(2, 1, u32::MAX),
            ],
        );
        round_trip(
            ListKind::DocTable,
            vec![
                Posting::row(3, "a"),
                Posting::row(4, ""),
                Posting::row(10, "üñí"),
            ],
        );
    }

    #[test]
    fn kinds_follow_index_names() {
        assert_eq!(ListKind::of("__ft:title"), ListKind::FullText);
        assert_eq!(ListKind::of(DOC_INDEX), ListKind::DocTable);
        for name in [
            DELETE_INDEX,
            SYNC_GROUP_INDEX,
            "teamId",
            "__ord:rank",
            "team_status",
        ] {
            assert_eq!(ListKind::of(name), ListKind::Plain);
        }
    }
}
