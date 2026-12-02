//! BM25 over the search index (RFC 0003 section 9.5).
//!
//! Every quantity is computed with IEEE-754 `+ - * /` only, in the order
//! written here, and the logarithm is [`det_ln`], a port of fdlibm's
//! `__ieee754_log` that uses only those operations. Platform `ln`
//! implementations differ in the last bit (system libm natively, Rust's
//! `libm` port in WASM, the JavaScript engine's own in TypeScript), so the
//! score of a document would otherwise depend on where it was computed. The
//! TypeScript twin in `packages/client/src/query-engine.ts`
//! (`indexBm25Score`) uses the same operations in the same order, checked bit
//! for bit against `packages/client/test/fixtures/bm25-vectors.json`.
//!
//! Order of operations (identical on both sides):
//!
//! ```text
//! n     = docs as f64                     (FieldStats.docs of the term's field)
//! avgdl = tokens as f64 / n, or 1.0 when docs == 0
//! df    = min(df, docs) as f64            (summed list counts, clamped)
//! idf   = det_ln(1.0 + (n - df + 0.5) / (df + 0.5))
//! dl    = decode_field_len(encode_field_len(len)) as f64
//! norm  = K1 * ((1.0 - B) + B * (dl / avgdl))
//! term  = idf * ((tf * (K1 + 1.0)) / (tf + norm))
//! score = ((0.0 + term_1) + term_2) + ...  over the document's terms with
//!         tf > 0, in ascending (field, token) byte order
//! ```

// fdlibm's constants, written as fdlibm writes them.
#![allow(clippy::excessive_precision)]

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::index::{decode_field_len, encode_field_len};
use crate::manifest::FieldStats;

pub const K1: f64 = 1.2;
pub const B: f64 = 0.75;

/// Collection statistics a ranked query is scored with. A `_score` cursor
/// carries the statistics of its first page, so every later page scores
/// with them.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ScoreStats {
    /// Per full-text field of the scored terms: live documents with a token
    /// in the field and their summed field length (`manifest.index.stats`).
    #[serde(default)]
    pub fields: BTreeMap<String, FieldStats>,
    /// Per field, per token: summed list counts over the index files.
    #[serde(default)]
    pub df: BTreeMap<String, BTreeMap<String, u64>>,
}

impl ScoreStats {
    pub fn field(&self, field: &str) -> FieldStats {
        self.fields.get(field).copied().unwrap_or_default()
    }

    pub fn df(&self, field: &str, token: &str) -> u64 {
        self.df
            .get(field)
            .and_then(|m| m.get(token))
            .copied()
            .unwrap_or(0)
    }
}

/// Field length as the index stores it (quantized to one byte).
pub fn quantized_len(len: u32) -> u32 {
    decode_field_len(encode_field_len(len))
}

pub fn idf(df: u64, docs: u64) -> f64 {
    let n = docs as f64;
    let df = df.min(docs) as f64;
    det_ln(1.0 + (n - df + 0.5) / (df + 0.5))
}

pub fn avg_len(stats: FieldStats) -> f64 {
    if stats.docs == 0 {
        1.0
    } else {
        stats.tokens as f64 / stats.docs as f64
    }
}

/// BM25 contribution of one term with frequency `tf >= 1` in a field of
/// quantized length `dl`.
pub fn term_score(tf: u32, dl: u32, idf: f64, avgdl: f64) -> f64 {
    let tf = f64::from(tf);
    let dl = f64::from(dl);
    let norm = K1 * ((1.0 - B) + B * (dl / avgdl));
    idf * ((tf * (K1 + 1.0)) / (tf + norm))
}

const LN2_HI: f64 = 6.931_471_803_691_238_164_90e-01; // 0x3fe62e42_fee00000
const LN2_LO: f64 = 1.908_214_929_270_587_700_02e-10; // 0x3dea39ef_35793c76
const TWO54: f64 = 1.801_439_850_948_198_400_00e+16; // 0x43500000_00000000
const LG1: f64 = 6.666_666_666_666_735_130e-01;
const LG2: f64 = 3.999_999_999_940_941_908e-01;
const LG3: f64 = 2.857_142_874_366_239_149e-01;
const LG4: f64 = 2.222_219_843_214_978_396e-01;
const LG5: f64 = 1.818_357_216_161_805_012e-01;
const LG6: f64 = 1.531_383_769_920_937_332e-01;
const LG7: f64 = 1.479_819_860_511_658_591e-01;

fn high_word(x: f64) -> i32 {
    (x.to_bits() >> 32) as u32 as i32
}

fn with_high_word(x: f64, hi: i32) -> f64 {
    f64::from_bits((u64::from(hi as u32) << 32) | (x.to_bits() & 0xffff_ffff))
}

/// Natural logarithm, bit-for-bit fdlibm `__ieee754_log` (error < 1 ulp),
/// using only IEEE-754 basic operations so every platform agrees.
pub fn det_ln(mut x: f64) -> f64 {
    let bits = x.to_bits();
    let mut hx = (bits >> 32) as u32 as i32;
    let lx = bits as u32;
    let mut k: i32 = 0;
    if hx < 0x0010_0000 {
        if ((hx & 0x7fff_ffff) as u32 | lx) == 0 {
            return f64::NEG_INFINITY;
        }
        if hx < 0 {
            return f64::NAN;
        }
        k -= 54;
        x *= TWO54;
        hx = high_word(x);
    }
    if hx >= 0x7ff0_0000 {
        return x + x;
    }
    k += (hx >> 20) - 1023;
    hx &= 0x000f_ffff;
    let i = (hx + 0x95f64) & 0x0010_0000;
    x = with_high_word(x, hx | (i ^ 0x3ff0_0000));
    k += i >> 20;
    let f = x - 1.0;
    if (0x000f_ffff & (2 + hx)) < 3 {
        if f == 0.0 {
            if k == 0 {
                return 0.0;
            }
            let dk = f64::from(k);
            return dk * LN2_HI + dk * LN2_LO;
        }
        let r = f * f * (0.5 - 0.333_333_333_333_333_33 * f);
        if k == 0 {
            return f - r;
        }
        let dk = f64::from(k);
        return dk * LN2_HI - ((r - dk * LN2_LO) - f);
    }
    let s = f / (2.0 + f);
    let dk = f64::from(k);
    let z = s * s;
    let mut i = hx - 0x6147a;
    let w = z * z;
    let j = 0x6b851 - hx;
    let t1 = w * (LG2 + w * (LG4 + w * LG6));
    let t2 = z * (LG1 + w * (LG3 + w * (LG5 + w * LG7)));
    i |= j;
    let r = t2 + t1;
    if i > 0 {
        let hfsq = 0.5 * f * f;
        if k == 0 {
            f - (hfsq - s * (hfsq + r))
        } else {
            dk * LN2_HI - ((hfsq - (s * (hfsq + r) + dk * LN2_LO)) - f)
        }
    } else if k == 0 {
        f - s * (f - r)
    } else {
        dk * LN2_HI - ((s * (f - r) - dk * LN2_LO) - f)
    }
}

/// One scored term of one document: `(field, token)` and its frequency and
/// raw field length in that document.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DocTerm<'a> {
    pub field: &'a str,
    pub token: &'a str,
    pub tf: u32,
    /// Quantized field length ([`quantized_len`]).
    pub dl: u32,
}

/// Sum of the term scores of one document. `terms` must be in ascending
/// `(field, token)` order and hold only terms with `tf >= 1`.
pub fn doc_score<'a>(terms: impl IntoIterator<Item = DocTerm<'a>>, stats: &ScoreStats) -> f64 {
    let mut score = 0.0;
    for t in terms {
        let fs = stats.field(t.field);
        let idf = idf(stats.df(t.field, t.token), fs.docs);
        score += term_score(t.tf, t.dl, idf, avg_len(fs));
    }
    score
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn det_ln_is_within_one_ulp_of_ln() {
        let mut x = 1.0e-300f64;
        while x < 1.0e300 {
            for v in [x, x * 1.000_001, x * 1.5, x * 2.999] {
                let a = det_ln(v);
                let b = v.ln();
                let ulp = (b.abs() * f64::EPSILON).max(f64::MIN_POSITIVE);
                assert!((a - b).abs() <= ulp, "ln({v}) = {a} vs {b}");
            }
            x *= 3.7;
        }
        assert_eq!(det_ln(1.0), 0.0);
        assert_eq!(det_ln(0.0), f64::NEG_INFINITY);
        assert!(det_ln(-1.0).is_nan());
        assert_eq!(det_ln(f64::INFINITY), f64::INFINITY);
        assert!((det_ln(5e-324) - 5e-324f64.ln()).abs() < 1e-12);
    }

    #[test]
    fn idf_is_positive_even_when_df_exceeds_docs() {
        assert!(idf(15, 10) > 0.0);
        assert_eq!(idf(15, 10), idf(10, 10));
        assert!(idf(1, 100) > idf(50, 100));
        assert_eq!(idf(0, 0), det_ln(2.0));
    }
}
