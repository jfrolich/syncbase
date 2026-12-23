//! An app's commands (`defineCommand`) run by the native engine. The server
//! runs the app's JS `apply` for every command and sends the ops it expanded
//! to, so a client's run only predicts the result until the commit arrives.
//!
//! A command runs through the app's handler (Swift, Kotlin) when it has one,
//! through the lockfile's declarative op otherwise, and a `serverOnly`
//! command without a handler is queued with no local effect: the server's
//! commit applies it.

use std::cell::Cell;
use std::sync::Arc;

use serde::Deserialize;
use serde_json::{json, Value};
use syncbase_core::{CommandHandler, CommandOpIR, MutationOp, RowState};

use crate::client_json::{app_row_from_engine, op_to_engine, value_from_engine};

/// The app's command handlers, called by the engine when a write or a rebase
/// expands a command it handles. `current_json` is the target row as an app
/// row (`{model, id, fields, crdt}`), `None` when absent or deleted;
/// `payload_json` is the payload as plain JSON. Returns `{"ops": [..]}` (the
/// client `MutationOp`s it expands to) or `{"error": ".."}`, which rejects
/// the write as a throwing JS `apply` does.
///
/// It runs synchronously while the engine is locked and again on every
/// rebase, so it must be deterministic and must not call the engine.
#[uniffi::export(with_foreign)]
pub trait NativeCommandHandler: Send + Sync {
    fn apply(
        &self,
        name: String,
        model: String,
        id: String,
        current_json: Option<String>,
        payload_json: String,
    ) -> String;
}

thread_local! {
    static IN_HANDLER: Cell<bool> = const { Cell::new(false) };
}

/// Whether this thread is inside a command handler (an engine call from it
/// would wait on the lock the engine holds).
pub(crate) fn in_handler() -> bool {
    IN_HANDLER.with(Cell::get)
}

struct HandlerScope;

impl HandlerScope {
    fn enter() -> Self {
        IN_HANDLER.with(|f| f.set(true));
        HandlerScope
    }
}

impl Drop for HandlerScope {
    fn drop(&mut self) {
        IN_HANDLER.with(|f| f.set(false));
    }
}

pub(crate) enum AppCommand {
    Foreign(String, Arc<dyn NativeCommandHandler>),
    Declarative(CommandOpIR),
    /// `serverOnly` without a handler: no local effect.
    Queued,
}

/// The commands an engine registers: each handled name, then the lockfile's
/// other commands (`commands_json`, the lockfile's `ir.commands`).
pub(crate) fn app_commands(
    commands_json: Option<&str>,
    handled: &[String],
    handler: Option<Arc<dyn NativeCommandHandler>>,
) -> Result<Vec<(String, AppCommand)>, serde_json::Error> {
    #[derive(Deserialize)]
    struct LockCommand {
        name: String,
        op: CommandOpIR,
    }
    let mut out = Vec::new();
    if let Some(h) = &handler {
        for name in handled {
            out.push((name.clone(), AppCommand::Foreign(name.clone(), h.clone())));
        }
    }
    let lock: Vec<LockCommand> = match commands_json {
        Some(s) if !s.trim().is_empty() => serde_json::from_str(s)?,
        _ => Vec::new(),
    };
    for c in lock {
        if handler.is_some() && handled.contains(&c.name) {
            continue;
        }
        let cmd = match c.op {
            CommandOpIR::ServerOnly => AppCommand::Queued,
            op => AppCommand::Declarative(op),
        };
        out.push((c.name, cmd));
    }
    Ok(out)
}

fn fail(model: &str, id: &str, what: impl std::fmt::Display) -> syncbase_core::Error {
    syncbase_core::Error::Validation(format!("command on {model}/{id}: {what}"))
}

impl CommandHandler for AppCommand {
    fn execute(
        &self,
        model: &str,
        id: &str,
        current: Option<&RowState>,
        payload: &syncbase_core::Value,
    ) -> syncbase_core::Result<Vec<MutationOp>> {
        let err = |e: &dyn std::fmt::Display| fail(model, id, e);
        let current = match current.filter(|r| !r.is_deleted()) {
            Some(r) => {
                let row = serde_json::to_value(r).map_err(|e| err(&e))?;
                Some(app_row_from_engine(&json!({ "model": model, "id": id }), &row).map_err(|e| err(&e))?)
            }
            None => None,
        };
        let payload = serde_json::to_value(payload)
            .map_err(|e| err(&e))
            .and_then(|p| value_from_engine(&p).map_err(|e| err(&e)))?;
        let ops: Vec<Value> = match self {
            AppCommand::Queued => return Ok(Vec::new()),
            AppCommand::Declarative(op) => {
                let fields = current.as_ref().map(|r| r["fields"].clone());
                match syncbase_core::eval_declarative_command(op, fields.as_ref(), &payload)? {
                    Some(patch) => vec![json!({ "op": "patch", "model": model, "id": id, "fields": patch })],
                    None => Vec::new(),
                }
            }
            AppCommand::Foreign(name, handler) => {
                let out = {
                    let _scope = HandlerScope::enter();
                    handler.apply(
                        name.clone(),
                        model.to_string(),
                        id.to_string(),
                        current.map(|r| r.to_string()),
                        payload.to_string(),
                    )
                };
                let out: Value = serde_json::from_str(&out).map_err(|e| err(&e))?;
                if let Some(e) = out.get("error") {
                    return Err(fail(model, id, e.as_str().map(str::to_string).unwrap_or_else(|| e.to_string())));
                }
                out.get("ops")
                    .and_then(Value::as_array)
                    .cloned()
                    .ok_or_else(|| fail(model, id, "handler returned neither ops nor error"))?
            }
        };
        ops.iter()
            .map(|op| {
                let engine_op = op_to_engine(op).map_err(|e| err(&e))?;
                let op: MutationOp = serde_json::from_value(engine_op).map_err(|e| err(&e))?;
                match syncbase_core::row_id_error(&op.row_key().id) {
                    Some(invalid) => Err(err(&invalid)),
                    None => Ok(op),
                }
            })
            .collect()
    }
}
