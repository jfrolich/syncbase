use std::borrow::Cow;
use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::query::canonical::{encode_compound_ordered_key, encode_ordered_index_key};
use crate::value::{RowState, Value};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum LoadStrategy {
    #[default]
    Instant,
    Placeholder,
    Partial,
    Explicit,
    Local,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum FieldType {
    String,
    Number,
    Boolean,
    Bytes,
    Json,
    Crdt,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FieldSchema {
    pub name: String,
    pub field_type: FieldType,
    #[serde(default)]
    pub indexed: bool,
    #[serde(default)]
    pub lazy: bool,
    /// Built-in CRDT codec for `FieldType::Crdt` fields (`pn_counter`,
    /// `lww_set`, `fractional_order`, `yrs`; dashed spellings accepted). Used by
    /// `BuiltInCrdtMerger` to fold update logs into a checkpoint on compaction.
    #[serde(default)]
    pub crdt_codec: Option<String>,
    /// Maintain a full-text token posting list (`__ft:<field>`) for this
    /// string field (see `tokenize_full_text`).
    #[serde(default)]
    pub full_text: bool,
}

/// Index-name prefix for full-text token posting lists.
pub const FULL_TEXT_INDEX_PREFIX: &str = "__ft:";

/// Posting-list index name holding full-text tokens for `field_name`.
pub fn full_text_index_name(field_name: &str) -> String {
    format!("{FULL_TEXT_INDEX_PREFIX}{field_name}")
}

/// Index-name prefix for order-preserving sort/range posting lists.
pub const ORDERED_INDEX_PREFIX: &str = "__ord:";

/// Posting-list index name holding ordered keys
/// ([`encode_ordered_index_key`]) for the `indexed` field `field_name`.
pub fn ordered_index_name(field_name: &str) -> String {
    format!("{ORDERED_INDEX_PREFIX}{field_name}")
}

/// Index-name prefix for the ordered list of a compound index.
pub const COMPOUND_ORDERED_INDEX_PREFIX: &str = "__ordx:";

/// Posting-list index name holding the ordered compound keys
/// ([`encode_compound_ordered_key`]) of the compound index `index_name`: the
/// keys sort as the field tuples do, so equality on leading fields and order
/// by the next one is a range read (RFC 0004 Phase 3b).
pub fn compound_ordered_index_name(index_name: &str) -> String {
    format!("{COMPOUND_ORDERED_INDEX_PREFIX}{index_name}")
}

fn compound_ordered_key(idx: &IndexSchema, row: &RowState) -> Option<String> {
    let values: Option<Vec<&Value>> = idx.fields.iter().map(|f| row.scalar_field(f)).collect();
    encode_compound_ordered_key(&values?)
}

/// Split `text` on non-alphanumeric Unicode chars, lowercase each token, and
/// return the sorted, deduplicated, non-empty tokens.
pub fn tokenize_full_text(text: &str) -> Vec<String> {
    let mut tokens: Vec<Cow<'_, str>> = full_text_words(text).collect();
    tokens.sort_unstable();
    tokens.dedup();
    tokens.into_iter().map(Cow::into_owned).collect()
}

/// The words of `text` in order, as [`tokenize_full_text`] splits and
/// lowercases them: borrowed unless lowercasing changes them.
fn full_text_words(text: &str) -> impl Iterator<Item = Cow<'_, str>> {
    let b = text.as_bytes();
    let mut at = 0;
    // Whether the char at `i` is alphanumeric, and its length; ASCII
    // without decoding.
    let char_at = move |i: usize| -> (bool, usize, bool) {
        let c = b[i];
        if c.is_ascii() {
            (c.is_ascii_alphanumeric(), 1, c.is_ascii_uppercase())
        } else {
            let ch = text[i..].chars().next().expect("a char boundary");
            (ch.is_alphanumeric(), ch.len_utf8(), true)
        }
    };
    std::iter::from_fn(move || {
        loop {
            if at >= b.len() {
                return None;
            }
            let (alnum, len, _) = char_at(at);
            if alnum {
                break;
            }
            at += len;
        }
        let start = at;
        let mut lower = true;
        while at < b.len() {
            let (alnum, len, changes) = char_at(at);
            if !alnum {
                break;
            }
            lower &= !changes;
            at += len;
        }
        let word = &text[start..at];
        Some(if lower { Cow::Borrowed(word) } else { Cow::Owned(word.to_lowercase()) })
    })
}

/// The terms of a full-text query: its words ([`tokenize_full_text`]), and with `prefix` the
/// word it ends in (when no separator follows it), which matches every word it starts. That
/// word is not among the whole words unless the query has it twice.
pub fn full_text_query_terms(query: &str, prefix: bool) -> (Vec<String>, Option<String>) {
    let mut whole = tokenize_full_text(query);
    if !prefix || !query.chars().last().is_some_and(char::is_alphanumeric) {
        return (whole, None);
    }
    let words = || query.split(|c: char| !c.is_alphanumeric()).filter(|t| !t.is_empty());
    let Some(last) = words().next_back().map(str::to_lowercase) else {
        return (whole, None);
    };
    if words().filter(|w| w.to_lowercase() == last).count() == 1 {
        whole.retain(|t| *t != last);
    }
    (whole, Some(last))
}

/// Whether the words of a text (sorted, as [`tokenize_full_text`] returns them) match a
/// full-text query's terms ([`full_text_query_terms`]).
pub fn full_text_matches(have: &[String], whole: &[String], prefix: Option<&str>) -> bool {
    whole.iter().all(|t| have.binary_search(t).is_ok())
        && prefix.is_none_or(|p| {
            let i = have.partition_point(|h| h.as_str() < p);
            have.get(i).is_some_and(|h| h.starts_with(p))
        })
}

/// The field length [`tokenize_full_text_counts`] reports (its number of
/// tokens before deduplication), without building the tokens.
pub fn full_text_len(text: &str) -> u32 {
    let n = text.split(|c: char| !c.is_alphanumeric()).filter(|t| !t.is_empty()).count();
    u32::try_from(n).unwrap_or(u32::MAX)
}

/// [`tokenize_full_text`] with term frequencies: the distinct tokens in
/// sorted order, each with its number of occurrences, and the field length
/// (the number of tokens before deduplication).
pub fn tokenize_full_text_counts(text: &str) -> (Vec<(String, u32)>, u32) {
    let mut tokens: Vec<Cow<'_, str>> = full_text_words(text).collect();
    let len = u32::try_from(tokens.len()).unwrap_or(u32::MAX);
    tokens.sort_unstable();
    let mut out: Vec<(String, u32)> = Vec::new();
    let mut i = 0;
    while i < tokens.len() {
        let n = tokens[i..].iter().take_while(|t| **t == tokens[i]).count();
        out.push((std::mem::take(&mut tokens[i]).into_owned(), u32::try_from(n).unwrap_or(u32::MAX)));
        i += n;
    }
    (out, len)
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct IndexSchema {
    pub name: String,
    /// Field names forming this equality/partial index.
    pub fields: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ModelSchema {
    pub name: String,
    #[serde(default)]
    pub load_strategy: LoadStrategy,
    #[serde(default)]
    pub fields: Vec<FieldSchema>,
    #[serde(default)]
    pub indexes: Vec<IndexSchema>,
    /// Sync group prefixes allowed to route this model (empty = unrestricted).
    #[serde(default)]
    pub allowed_sync_group_prefixes: Vec<String>,
}

impl ModelSchema {
    fn is_indexed(&self, field: &str) -> bool {
        self.fields.iter().any(|f| f.indexed && f.name == field)
    }

    /// The field lists whose `Value::to_index_key` equality keys (joined by
    /// `\x1f`) the name `index` stands for in a key scan: the `indexed`
    /// field of that name, and every declared index of that name.
    pub fn equality_sources(&self, index: &str) -> Vec<Vec<String>> {
        let mut out = Vec::new();
        if self.is_indexed(index) {
            out.push(vec![index.to_string()]);
        }
        for idx in &self.indexes {
            if idx.name == index && !idx.fields.is_empty() {
                out.push(idx.fields.clone());
            }
        }
        out
    }

    /// Whether the store keeps an equality list named `index` (one list per
    /// index, RFC 0004 section 10.6): only for a declared single-field index
    /// over a field that is not `indexed`. An `indexed` field keeps only its
    /// `__ord:` list and a compound index only its `__ordx:` list; a key scan
    /// of their names is answered from those ([`Self::equality_sources`]).
    pub fn stores_equality_list(&self, index: &str) -> bool {
        let sources = self.equality_sources(index);
        !sources.is_empty() && sources.iter().all(|f| f.len() == 1 && !self.is_indexed(&f[0]))
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SchemaDescriptor {
    pub models: BTreeMap<String, ModelSchema>,
}

impl SchemaDescriptor {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn add_model(&mut self, model: ModelSchema) {
        self.models.insert(model.name.clone(), model);
    }

    pub fn get_model(&self, name: &str) -> Option<&ModelSchema> {
        self.models.get(name)
    }

    /// The keys of one index of `row`: exactly the values that
    /// [`Self::extract_index_keys`] pairs with `index_name`, without
    /// computing the other indexes (full-text tokens above all).
    pub fn extract_index_keys_for(&self, model_name: &str, row: &RowState, index_name: &str) -> Vec<String> {
        if row.is_deleted() {
            return Vec::new();
        }
        let Some(model) = self.models.get(model_name) else {
            return Vec::new();
        };
        let ordered = index_name.strip_prefix(ORDERED_INDEX_PREFIX);
        let compound_ordered = index_name.strip_prefix(COMPOUND_ORDERED_INDEX_PREFIX);
        let full_text = index_name.strip_prefix(FULL_TEXT_INDEX_PREFIX);
        let mut keys = Vec::new();
        for f in &model.fields {
            if f.indexed && ordered == Some(f.name.as_str()) {
                if let Some(k) = row.scalar_field(&f.name).and_then(encode_ordered_index_key) {
                    keys.push(k);
                }
            }
        }
        for idx in &model.indexes {
            if idx.fields.len() >= 2 && compound_ordered == Some(idx.name.as_str()) {
                keys.extend(compound_ordered_key(idx, row));
            }
            if idx.fields.len() != 1 || idx.name != index_name || !model.stores_equality_list(&idx.name) {
                continue;
            }
            if let Some(k) = row.scalar_field(&idx.fields[0]).and_then(|v| v.to_index_key()) {
                keys.push(k);
            }
        }
        for f in &model.fields {
            if f.full_text && full_text == Some(f.name.as_str()) {
                if let Some(Value::String(s)) = row.scalar_field(&f.name) {
                    keys.extend(tokenize_full_text(s));
                }
            }
        }
        keys
    }

    /// Extract `(index_name, encoded_key)` entries for a live row based on the
    /// model's declared indexed fields and compound indexes:
    ///
    /// One list per index (RFC 0004 section 10.6):
    ///
    /// - `indexed` field `f`: an ordered posting under `__ord:f`
    ///   (`encode_ordered_index_key`, every non-null value), which answers
    ///   equality, range, prefix and ordered scans.
    /// - index of two or more fields: an ordered posting under
    ///   `__ordx:<index>` ([`encode_compound_ordered_key`]).
    /// - index of one field that is not `indexed`: an equality posting under
    ///   the index name (`Value::to_index_key`); over an `indexed` field it
    ///   adds nothing.
    /// - `full_text` field `f`: one `__ft:f` posting per token.
    pub fn extract_index_keys(&self, model_name: &str, row: &RowState) -> Vec<(String, String)> {
        let mut keys = self.extract_plain_index_keys(model_name, row);
        let Some(model) = self.models.get(model_name) else {
            return keys;
        };
        if row.is_deleted() {
            return keys;
        }
        for f in &model.fields {
            if !f.full_text {
                continue;
            }
            if let Some(Value::String(s)) = row.scalar_field(&f.name) {
                let index_name = full_text_index_name(&f.name);
                for token in tokenize_full_text(s) {
                    keys.push((index_name.clone(), token));
                }
            }
        }
        keys
    }

    /// [`Self::extract_index_keys`] without the full-text tokens (whose
    /// frequencies [`crate::index::maintain::DocEntries`] counts itself).
    pub fn extract_plain_index_keys(&self, model_name: &str, row: &RowState) -> Vec<(String, String)> {
        if row.is_deleted() {
            return Vec::new();
        }
        let Some(model) = self.models.get(model_name) else {
            return Vec::new();
        };
        let mut keys = Vec::new();

        for f in &model.fields {
            if !f.indexed {
                continue;
            }
            let Some(val) = row.scalar_field(&f.name) else {
                continue;
            };
            if let Some(ord_key) = encode_ordered_index_key(val) {
                keys.push((ordered_index_name(&f.name), ord_key));
            }
        }

        for idx in &model.indexes {
            if idx.fields.is_empty() {
                continue;
            }
            if idx.fields.len() == 1 {
                if model.stores_equality_list(&idx.name) {
                    if let Some(k) = row.scalar_field(&idx.fields[0]).and_then(|v| v.to_index_key()) {
                        keys.push((idx.name.clone(), k));
                    }
                }
            } else if let Some(k) = compound_ordered_key(idx, row) {
                keys.push((compound_ordered_index_name(&idx.name), k));
            }
        }
        keys
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::value::{FieldEntry, FieldValue};

    #[test]
    fn the_word_being_typed_matches_the_words_it_starts() {
        let have = tokenize_full_text("Segment cache eviction");
        let m = |q: &str, prefix| {
            let (whole, last) = full_text_query_terms(q, prefix);
            full_text_matches(&have, &whole, last.as_deref())
        };
        assert!(m("segment c", true));
        assert!(m("seg", true));
        assert!(!m("segment c", false), "without prefix every word is whole");
        assert!(!m("segment c ", true), "a separator after the word makes it whole");
        assert!(!m("segment x", true));
        assert!(m("cache cache", true), "a word given twice is also whole");
        assert_eq!(full_text_query_terms("Rust seg", true), (vec!["rust".to_string()], Some("seg".to_string())));
        assert_eq!(full_text_query_terms("  ", true), (Vec::new(), None));
    }

    /// The tokenizer splits and lowercases as `str::split` on
    /// non-alphanumeric chars and `str::to_lowercase` do, Unicode included.
    #[test]
    fn tokens_are_the_lowercased_alphanumeric_runs() {
        for text in [
            "",
            "  --  ",
            "Fix the Cache, fix THE cache; fix-it 42x",
            "ÉCOLE école Straße ΟΔΟΣ ὈΔΥΣΣΕΎΣ İstanbul ǅemal",
            "日本語のテキスト and 中文,mixed٣٤ digits",
            "tab\tnew\nline\u{a0}nbsp e\u{301}tude",
        ] {
            let mut words: Vec<String> = text
                .split(|c: char| !c.is_alphanumeric())
                .filter(|t| !t.is_empty())
                .map(str::to_lowercase)
                .collect();
            let len = words.len() as u32;
            words.sort();
            let mut counts: Vec<(String, u32)> = Vec::new();
            for w in &words {
                match counts.last_mut() {
                    Some((last, n)) if last == w => *n += 1,
                    _ => counts.push((w.clone(), 1)),
                }
            }
            assert_eq!(tokenize_full_text_counts(text), (counts.clone(), len), "{text:?}");
            words.dedup();
            assert_eq!(tokenize_full_text(text), words, "{text:?}");
            assert_eq!(full_text_len(text), len, "{text:?}");
        }
    }

    #[test]
    fn keys_of_one_index_match_the_full_extraction() {
        let schema: SchemaDescriptor = serde_json::from_str(
            r#"{"models":{"M":{"name":"M","fields":[
            {"name":"title","fieldType":"string","fullText":true,"indexed":true},
            {"name":"team","fieldType":"string","indexed":true},
            {"name":"n","fieldType":"number","indexed":true},
            {"name":"body","fieldType":"string"}],
            "indexes":[{"name":"team_n","fields":["team","n"]},{"name":"team","fields":["team"]}]}}}"#,
        )
        .unwrap();
        let mut row = RowState::default();
        for (name, value) in [
            ("title", Value::String("Hello hello World".into())),
            ("team", Value::String("eng".into())),
            ("n", Value::F64(2.5)),
            ("body", Value::String("x".into())),
        ] {
            row.fields.insert(name.into(), FieldEntry { seq: 1, value: FieldValue::Scalar(value) });
        }
        let all = schema.extract_index_keys("M", &row);
        let names: std::collections::BTreeSet<&String> = all.iter().map(|(n, _)| n).collect();
        assert!(names.len() >= 5, "{names:?}");
        for name in names.iter().copied().chain([&"body".to_string(), &"missing".to_string()]) {
            let mut want: Vec<String> =
                all.iter().filter(|(n, _)| n == name).map(|(_, v)| v.clone()).collect();
            let mut got = schema.extract_index_keys_for("M", &row, name);
            want.sort();
            got.sort();
            assert_eq!(got, want, "{name}");
        }
    }
}
