use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::query::canonical::encode_ordered_index_key;
use crate::value::{RowState, Value};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum LoadStrategy {
    Instant,
    Placeholder,
    Lazy,
    #[default]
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

/// Split `text` on non-alphanumeric Unicode chars, lowercase each token, and
/// return the sorted, deduplicated, non-empty tokens.
pub fn tokenize_full_text(text: &str) -> Vec<String> {
    let mut tokens: Vec<String> = text
        .split(|c: char| !c.is_alphanumeric())
        .filter(|t| !t.is_empty())
        .map(str::to_lowercase)
        .collect();
    tokens.sort();
    tokens.dedup();
    tokens
}

/// [`tokenize_full_text`] with term frequencies: the distinct tokens in
/// sorted order, each with its number of occurrences, and the field length
/// (the number of tokens before deduplication).
pub fn tokenize_full_text_counts(text: &str) -> (Vec<(String, u32)>, u32) {
    let mut tokens: Vec<String> = text
        .split(|c: char| !c.is_alphanumeric())
        .filter(|t| !t.is_empty())
        .map(str::to_lowercase)
        .collect();
    let len = u32::try_from(tokens.len()).unwrap_or(u32::MAX);
    tokens.sort();
    let mut out: Vec<(String, u32)> = Vec::new();
    for t in tokens {
        match out.last_mut() {
            Some((last, n)) if *last == t => *n = n.saturating_add(1),
            _ => out.push((t, 1)),
        }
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
        let full_text = index_name.strip_prefix(FULL_TEXT_INDEX_PREFIX);
        let mut keys = Vec::new();
        for f in &model.fields {
            if f.indexed && f.name == index_name {
                if let Some(k) = row.scalar_field(&f.name).and_then(|v| v.to_index_key()) {
                    keys.push(k);
                }
            }
            if f.indexed && ordered == Some(f.name.as_str()) {
                if let Some(k) = row.scalar_field(&f.name).and_then(encode_ordered_index_key) {
                    keys.push(k);
                }
            }
        }
        for idx in &model.indexes {
            if idx.fields.is_empty() || idx.name != index_name {
                continue;
            }
            let parts: Option<Vec<String>> = idx
                .fields
                .iter()
                .map(|f| row.scalar_field(f).and_then(|v| v.to_index_key()))
                .collect();
            if let Some(parts) = parts {
                keys.push(parts.join("\x1f"));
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
    /// - `indexed` field `f`: an equality posting under `f` (`Value::to_index_key`)
    ///   plus an ordered posting under `__ord:f` (`encode_ordered_index_key`,
    ///   every non-null value) for range, prefix, and ordered scans.
    /// - compound index: one `\x1f`-joined equality posting.
    /// - `full_text` field `f`: one `__ft:f` posting per token.
    pub fn extract_index_keys(&self, model_name: &str, row: &RowState) -> Vec<(String, String)> {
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
            if let Some(eq_key) = val.to_index_key() {
                keys.push((f.name.clone(), eq_key));
            }
            if let Some(ord_key) = encode_ordered_index_key(val) {
                keys.push((ordered_index_name(&f.name), ord_key));
            }
        }

        for idx in &model.indexes {
            if idx.fields.is_empty() {
                continue;
            }
            let mut parts = Vec::with_capacity(idx.fields.len());
            let mut all_present = true;
            for fname in &idx.fields {
                if let Some(val) = row.scalar_field(fname).and_then(|v| v.to_index_key()) {
                    parts.push(val);
                } else {
                    all_present = false;
                    break;
                }
            }
            if all_present {
                keys.push((idx.name.clone(), parts.join("\x1f")));
            }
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
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::value::{FieldEntry, FieldValue};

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
