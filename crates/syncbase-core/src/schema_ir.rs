//! Canonical language-neutral `SchemaIR` (`schema.ir.json`, produced by
//! `compileSchemaToIR` in `packages/schema/src/schema.ts`) plus evaluators for
//! sync-group templates and declarative commands that match the TS codegen.

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value as Json};

use crate::error::{Error, Result};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ScalarKind {
    String,
    Int,
    Float,
    Bool,
    Json,
    Enum,
    Ref,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BuiltinCrdtKind {
    Yjs,
    FractionalOrder,
    PnCounter,
    LwwSet,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum IrLoadStrategy {
    Instant,
    Partial,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FieldIR {
    pub name: String,
    pub kind: ScalarKind,
    pub indexed: bool,
    pub optional: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_value: Option<Json>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enum_values: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ref_model: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CrdtFieldIR {
    pub name: String,
    pub codec: BuiltinCrdtKind,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HasManyIR {
    pub name: String,
    pub target: String,
    pub foreign_key: String,
    pub load: IrLoadStrategy,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ModelIR {
    pub name: String,
    pub load_strategy: IrLoadStrategy,
    pub sync_groups: Vec<String>,
    pub fields: Vec<FieldIR>,
    #[serde(default)]
    pub crdt_fields: Vec<CrdtFieldIR>,
    #[serde(default)]
    pub has_many: Vec<HasManyIR>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    tag = "kind",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum CommandOpIR {
    Increment {
        field: String,
        by_payload_field: String,
    },
    Set {
        field: String,
        from_payload_field: String,
    },
    SetAdd {
        field: String,
        from_payload_field: String,
    },
    SetRemove {
        field: String,
        from_payload_field: String,
    },
    Append {
        field: String,
        from_payload_field: String,
    },
    ServerOnly,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CommandIR {
    pub name: String,
    pub model: String,
    pub payload: Vec<FieldIR>,
    pub op: CommandOpIR,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SchemaIR {
    pub ir_version: u32,
    pub schema_version: u32,
    pub schema_hash: String,
    pub models: Vec<ModelIR>,
    pub commands: Vec<CommandIR>,
}

impl SchemaIR {
    pub fn from_json(json: &str) -> Result<Self> {
        let ir: SchemaIR =
            serde_json::from_str(json).map_err(|e| Error::Serialization(e.to_string()))?;
        if ir.ir_version != 1 {
            return Err(Error::Validation(format!(
                "unsupported SchemaIR irVersion {}",
                ir.ir_version
            )));
        }
        Ok(ir)
    }

    pub fn model(&self, name: &str) -> Option<&ModelIR> {
        self.models.iter().find(|m| m.name == name)
    }

    pub fn command(&self, name: &str) -> Option<&CommandIR> {
        self.commands.iter().find(|c| c.name == name)
    }
}

/// JS `String(value)` for JSON values.
fn js_string(v: Option<&Json>) -> String {
    match v {
        None => "undefined".to_string(),
        Some(Json::Null) => "null".to_string(),
        Some(Json::Bool(b)) => b.to_string(),
        Some(Json::Number(n)) => js_number_string(n.as_f64().unwrap_or(f64::NAN)),
        Some(Json::String(s)) => s.clone(),
        Some(Json::Array(items)) => items
            .iter()
            .map(|i| match i {
                Json::Null => String::new(),
                other => js_string(Some(other)),
            })
            .collect::<Vec<_>>()
            .join(","),
        Some(Json::Object(_)) => "[object Object]".to_string(),
    }
}

fn js_number_string(n: f64) -> String {
    if n.is_nan() {
        "NaN".into()
    } else if n.is_infinite() {
        if n > 0.0 { "Infinity" } else { "-Infinity" }.into()
    } else if n == n.trunc() && n.abs() < 1e21 {
        format!("{}", n as i128)
    } else {
        format!("{n}")
    }
}

/// JS `Number(value)` for JSON values (NaN when not numeric).
fn js_number(v: Option<&Json>) -> f64 {
    match v {
        None => f64::NAN,
        Some(Json::Null) => 0.0,
        Some(Json::Bool(b)) => f64::from(u8::from(*b)),
        Some(Json::Number(n)) => n.as_f64().unwrap_or(f64::NAN),
        Some(Json::String(s)) => {
            let t = s.trim();
            if t.is_empty() {
                0.0
            } else {
                t.parse::<f64>().unwrap_or(f64::NAN)
            }
        }
        Some(Json::Array(a)) if a.is_empty() => 0.0,
        Some(Json::Array(a)) if a.len() == 1 => {
            js_number(Some(&Json::String(js_string(a.first()))))
        }
        Some(_) => f64::NAN,
    }
}

fn json_number(n: f64) -> Result<Json> {
    if n.fract() == 0.0 && n.abs() <= 9_007_199_254_740_991.0 {
        return Ok(Json::from(n as i64));
    }
    serde_json::Number::from_f64(n)
        .map(Json::Number)
        .ok_or_else(|| Error::Validation(format!("increment produced non-finite number {n}")))
}

/// Interpolate `{field}` placeholders in sync-group templates (e.g.
/// `"team:{teamId}"`) from a row object, like the generated TS
/// `` `team:${row.teamId}` ``. Missing fields render as `undefined`, as in TS.
pub fn eval_sync_groups<S: AsRef<str>>(templates: &[S], row: &Json) -> Vec<String> {
    templates
        .iter()
        .map(|tpl| {
            let tpl = tpl.as_ref();
            let mut out = String::with_capacity(tpl.len());
            let mut rest = tpl;
            while let Some(start) = rest.find('{') {
                let after = &rest[start + 1..];
                let name_len = after
                    .find(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
                    .unwrap_or(after.len());
                if name_len > 0 && after[name_len..].starts_with('}') {
                    out.push_str(&rest[..start]);
                    out.push_str(&js_string(row.get(&after[..name_len])));
                    rest = &after[name_len + 1..];
                } else {
                    out.push_str(&rest[..=start]);
                    rest = after;
                }
            }
            out.push_str(rest);
            out
        })
        .collect()
}

/// Evaluate a declarative command op against the current row (a JSON object
/// of field values, or `None` if absent) and the command payload, returning the
/// fields to patch. `serverOnly` commands return `None` (no optimistic patch).
/// Semantics follow the generated TS command bodies in `codegen.ts`.
pub fn eval_declarative_command(
    cmd: &CommandOpIR,
    current_row: Option<&Json>,
    payload: &Json,
) -> Result<Option<Map<String, Json>>> {
    let current = |field: &str| current_row.and_then(|r| r.get(field));
    let (field, value) = match cmd {
        CommandOpIR::ServerOnly => return Ok(None),
        CommandOpIR::Increment {
            field,
            by_payload_field,
        } => {
            let prev = match current(field) {
                None | Some(Json::Null) => 0.0,
                Some(v) => js_number(Some(v)),
            };
            let next = prev + js_number(payload.get(by_payload_field));
            (field, json_number(next)?)
        }
        CommandOpIR::Set {
            field,
            from_payload_field,
        } => (
            field,
            payload
                .get(from_payload_field)
                .cloned()
                .unwrap_or(Json::Null),
        ),
        CommandOpIR::SetAdd {
            field,
            from_payload_field,
        } => {
            let mut items = match current(field) {
                Some(Json::Array(items)) => items.clone(),
                _ => Vec::new(),
            };
            let item = payload
                .get(from_payload_field)
                .cloned()
                .unwrap_or(Json::Null);
            if !items.contains(&item) {
                items.push(item);
            }
            (field, Json::Array(items))
        }
        CommandOpIR::SetRemove {
            field,
            from_payload_field,
        } => {
            let item = payload
                .get(from_payload_field)
                .cloned()
                .unwrap_or(Json::Null);
            let items = match current(field) {
                Some(Json::Array(items)) => items.iter().filter(|x| **x != item).cloned().collect(),
                _ => Vec::new(),
            };
            (field, Json::Array(items))
        }
        CommandOpIR::Append {
            field,
            from_payload_field,
        } => {
            let prev = match current(field) {
                None | Some(Json::Null) => String::new(),
                Some(v) => js_string(Some(v)),
            };
            (
                field,
                Json::String(prev + &js_string(payload.get(from_payload_field))),
            )
        }
    };
    let mut patch = Map::new();
    patch.insert(field.clone(), value);
    Ok(Some(patch))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const IR: &str = r#"{
      "irVersion": 1, "schemaVersion": 2, "schemaHash": "deadbeef",
      "models": [{
        "name": "Issue", "loadStrategy": "instant", "syncGroups": ["team:{teamId}", "all"],
        "fields": [
          {"name": "teamId", "kind": "ref", "indexed": true, "optional": false, "refModel": "Team"},
          {"name": "status", "kind": "enum", "indexed": false, "optional": false, "enumValues": ["todo", "done"], "defaultValue": "todo"}
        ],
        "crdtFields": [{"name": "rank", "codec": "fractional_order"}],
        "hasMany": []
      }],
      "commands": [
        {"name": "bump", "model": "Issue", "payload": [{"name": "by", "kind": "int", "indexed": false, "optional": false}],
         "op": {"kind": "increment", "field": "votes", "byPayloadField": "by"}},
        {"name": "close", "model": "Issue", "payload": [], "op": {"kind": "serverOnly"}}
      ]
    }"#;

    #[test]
    fn parses_schema_ir() {
        let ir = SchemaIR::from_json(IR).unwrap();
        let issue = ir.model("Issue").unwrap();
        assert_eq!(issue.crdt_fields[0].codec, BuiltinCrdtKind::FractionalOrder);
        assert_eq!(issue.fields[1].default_value, Some(json!("todo")));
        assert_eq!(
            ir.command("bump").unwrap().op,
            CommandOpIR::Increment {
                field: "votes".into(),
                by_payload_field: "by".into()
            }
        );
        assert_eq!(ir.command("close").unwrap().op, CommandOpIR::ServerOnly);
        let round: SchemaIR = serde_json::from_str(&serde_json::to_string(&ir).unwrap()).unwrap();
        assert_eq!(round, ir);
    }

    #[test]
    fn evaluates_sync_group_templates() {
        let row = json!({"id": "i1", "teamId": "t9", "n": 3});
        assert_eq!(
            eval_sync_groups(
                &["team:{teamId}", "issue:{id}/{n}", "{missing}", "x{y"],
                &row
            ),
            vec!["team:t9", "issue:i1/3", "undefined", "x{y"]
        );
    }

    #[test]
    fn evaluates_declarative_commands() {
        let inc = CommandOpIR::Increment {
            field: "votes".into(),
            by_payload_field: "by".into(),
        };
        let row = json!({"votes": 2, "tags": ["a"], "log": "x"});
        let p = eval_declarative_command(&inc, Some(&row), &json!({"by": 3}))
            .unwrap()
            .unwrap();
        assert_eq!(p["votes"], json!(5));
        let p = eval_declarative_command(&inc, None, &json!({"by": 0.5}))
            .unwrap()
            .unwrap();
        assert_eq!(p["votes"], json!(0.5));
        assert!(eval_declarative_command(&inc, None, &json!({"by": "x"})).is_err());

        let set = CommandOpIR::Set {
            field: "status".into(),
            from_payload_field: "s".into(),
        };
        let p = eval_declarative_command(&set, Some(&row), &json!({"s": "done"}))
            .unwrap()
            .unwrap();
        assert_eq!(p["status"], json!("done"));

        let add = CommandOpIR::SetAdd {
            field: "tags".into(),
            from_payload_field: "t".into(),
        };
        let p = eval_declarative_command(&add, Some(&row), &json!({"t": "b"}))
            .unwrap()
            .unwrap();
        assert_eq!(p["tags"], json!(["a", "b"]));
        let p = eval_declarative_command(&add, Some(&row), &json!({"t": "a"}))
            .unwrap()
            .unwrap();
        assert_eq!(p["tags"], json!(["a"]));

        let rm = CommandOpIR::SetRemove {
            field: "tags".into(),
            from_payload_field: "t".into(),
        };
        let p = eval_declarative_command(&rm, Some(&row), &json!({"t": "a"}))
            .unwrap()
            .unwrap();
        assert_eq!(p["tags"], json!([]));

        let app = CommandOpIR::Append {
            field: "log".into(),
            from_payload_field: "s".into(),
        };
        let p = eval_declarative_command(&app, Some(&row), &json!({"s": 1}))
            .unwrap()
            .unwrap();
        assert_eq!(p["log"], json!("x1"));
        let p = eval_declarative_command(&app, None, &json!({"s": "y"}))
            .unwrap()
            .unwrap();
        assert_eq!(p["log"], json!("y"));

        assert_eq!(
            eval_declarative_command(&CommandOpIR::ServerOnly, None, &json!({})).unwrap(),
            None
        );
    }
}
