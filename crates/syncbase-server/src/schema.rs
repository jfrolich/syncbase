//! `--schema`: a raw `SchemaDescriptor` JSON, a `syncbase.lock.json`
//! lockfile (`{ lockfileVersion: 1, schemaVersion, minClientVersion, ir }`)
//! or a bare schema IR (`{ irVersion: 1, models: [...] }`). An IR becomes the
//! descriptor `schemaDescriptorOfIR` (`packages/client/src/schema.ts`) makes.

use serde_json::{json, Map, Value as Json};
use syncbase_core::SchemaDescriptor;

/// A schema and the versions it is served as.
#[derive(Debug, Clone)]
pub struct LoadedSchema {
    pub descriptor: SchemaDescriptor,
    pub schema_version: u32,
    pub min_client_version: u32,
}

pub fn load(bytes: &[u8]) -> Result<LoadedSchema, String> {
    let raw: Json = serde_json::from_slice(bytes).map_err(|e| format!("invalid JSON: {e}"))?;
    let version = |v: Option<&Json>| v.and_then(Json::as_u64).map_or(1, |n| n.max(1) as u32);
    if raw.get("lockfileVersion").is_some() {
        let ir = raw.get("ir").ok_or("a lockfile without `ir`")?;
        return Ok(LoadedSchema {
            descriptor: descriptor_of_ir(ir)?,
            schema_version: version(raw.get("schemaVersion")),
            min_client_version: version(raw.get("minClientVersion")),
        });
    }
    if raw.get("irVersion").is_some() {
        return Ok(LoadedSchema {
            descriptor: descriptor_of_ir(&raw)?,
            schema_version: version(raw.get("schemaVersion")),
            min_client_version: version(raw.get("minClientVersion")),
        });
    }
    let descriptor =
        serde_json::from_value(raw).map_err(|e| format!("not a SchemaDescriptor: {e}"))?;
    Ok(LoadedSchema {
        descriptor,
        schema_version: 1,
        min_client_version: 1,
    })
}

/// `fieldTypeOfKind`.
fn field_type(kind: &str) -> Result<&'static str, String> {
    Ok(match kind {
        "int" | "float" => "number",
        "bool" => "boolean",
        "bytes" => "bytes",
        "json" => "json",
        "string" | "enum" | "ref" => "string",
        other => {
            return Err(format!(
                "unknown field kind '{other}' in the schema lockfile: it was written by a newer syncbase"
            ))
        }
    })
}

/// `engineCrdtCodecName`.
fn crdt_codec(name: &str) -> String {
    let canonical = name.trim().to_lowercase().replace('-', "_");
    match canonical.as_str() {
        "yjs" | "yrs" => "yrs".into(),
        "pn_counter" | "lww_set" | "fractional_order" => canonical,
        _ => name.to_string(),
    }
}

/// `schemaDescriptorOfIR`.
fn descriptor_of_ir(ir: &Json) -> Result<SchemaDescriptor, String> {
    let empty = Vec::new();
    let list = |v: &Json, k: &str| v.get(k).and_then(Json::as_array).unwrap_or(&empty).clone();
    let str_of = |v: &Json, k: &str| {
        v.get(k)
            .and_then(Json::as_str)
            .unwrap_or_default()
            .to_string()
    };
    let mut models = Map::new();
    let ir_models = ir
        .get("models")
        .and_then(Json::as_array)
        .ok_or("schema IR without `models`")?;
    for m in ir_models {
        let name = str_of(m, "name");
        let mut fields = Vec::new();
        for f in list(m, "fields") {
            let mut field = json!({
                "name": str_of(&f, "name"),
                "fieldType": field_type(&str_of(&f, "kind"))?,
                "indexed": f.get("indexed").and_then(Json::as_bool).unwrap_or(false),
                "lazy": f.get("lazy").and_then(Json::as_bool).unwrap_or(false),
            });
            if f.get("fullText").and_then(Json::as_bool) == Some(true) {
                field["fullText"] = Json::Bool(true);
            }
            fields.push(field);
        }
        for c in list(m, "crdtFields") {
            fields.push(json!({
                "name": str_of(&c, "name"),
                "fieldType": "crdt",
                "indexed": false,
                "lazy": c.get("lazy").and_then(Json::as_bool).unwrap_or(true),
                "crdtCodec": crdt_codec(&str_of(&c, "codec")),
            }));
        }
        let indexes: Vec<Json> = list(m, "indexes")
            .iter()
            .map(|i| json!({ "name": str_of(i, "name"), "fields": i.get("fields").cloned().unwrap_or(json!([])) }))
            .collect();
        models.insert(
            name.clone(),
            json!({
                "name": name,
                "loadStrategy": m.get("loadStrategy").cloned().unwrap_or(json!("instant")),
                "fields": fields,
                "indexes": indexes,
                "allowedSyncGroupPrefixes": m.get("allowedSyncGroupPrefixes").cloned().unwrap_or(json!([])),
            }),
        );
    }
    serde_json::from_value(json!({ "models": models })).map_err(|e| format!("schema IR: {e}"))
}
