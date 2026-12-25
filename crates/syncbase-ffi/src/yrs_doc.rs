//! Thread-safe `yrs` (Yjs-compatible) rich-text document for native apps.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard};

use serde::{Deserialize, Serialize};
use serde_json::{Map as JsonMap, Value as JsonValue};
use yrs::block::ClientID;
use yrs::branch::{Branch, BranchPtr};
use syncbase_core::yjs::{self, Form, Id, YjsUpdate};
use yrs::types::text::YChange;
use yrs::types::{Attrs, SharedRef};
use yrs::updates::decoder::Decode;
use yrs::{
    Any, ArrayRef, Assoc, BranchID, Doc, GetString, Array, Hook, IndexScope, IndexedSequence, Map, MapRef,
    Number, OffsetKind, Options, Out, ReadTxn, StateVector, StickyIndex, Text, Transact, Update, Xml,
    XmlElementPrelim, XmlElementRef, XmlFragment, XmlFragmentRef, XmlOut, XmlTextPrelim,
    XmlTextRef, ID,
};

use crate::{FfiError, FfiResult};

fn yrs_err(e: impl std::fmt::Display) -> FfiError {
    FfiError::Yrs { msg: e.to_string() }
}

/// JSON representation of a node inside a Yjs `XmlFragment` (compatible with
/// Tiptap / ProseMirror's `Y.XmlElement` + `Y.XmlText` tree).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(tag = "kind", rename_all = "lowercase")]
enum XmlNodeJson {
    Element {
        tag: String,
        #[serde(default)]
        attrs: JsonMap<String, JsonValue>,
        #[serde(default)]
        children: Vec<XmlNodeJson>,
    },
    Text {
        #[serde(default)]
        deltas: Vec<XmlDeltaJson>,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
struct XmlDeltaJson {
    insert: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    attrs: Option<JsonMap<String, JsonValue>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct RelIdJson {
    client: u64,
    clock: u32,
}

/// Wire format of Yjs `relativePositionToJSON` / `createRelativePositionFromJSON`.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct RelPosJson {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    r#type: Option<RelIdJson>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    tname: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    item: Option<RelIdJson>,
    #[serde(default)]
    assoc: i8,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ResolvedPosJson {
    path: Vec<u32>,
    index: u32,
    #[serde(rename = "isText")]
    is_text: bool,
}

fn any_to_json(any: &Any) -> JsonValue {
    match any {
        Any::Null | Any::Undefined => JsonValue::Null,
        Any::Bool(b) => JsonValue::Bool(*b),
        Any::Number(Number::Int(i)) => JsonValue::Number((*i).into()),
        Any::Number(Number::Float(n)) => {
            if n.is_finite()
                && n.fract() == 0.0
                && *n >= i64::MIN as f64
                && *n <= i64::MAX as f64
            {
                JsonValue::Number((*n as i64).into())
            } else {
                serde_json::Number::from_f64(*n)
                    .map(JsonValue::Number)
                    .unwrap_or(JsonValue::Null)
            }
        }
        Any::String(s) => JsonValue::String(s.to_string()),
        Any::Buffer(b) => JsonValue::Array(b.iter().map(|x| JsonValue::from(*x)).collect()),
        Any::Array(arr) => JsonValue::Array(arr.iter().map(any_to_json).collect()),
        Any::Map(map) => {
            let mut out = JsonMap::with_capacity(map.len());
            for (k, v) in map.iter() {
                out.insert(k.clone(), any_to_json(v));
            }
            JsonValue::Object(out)
        }
    }
}

/// Convert JSON to `yrs::Any`, using `Any::Number` for all JSON numbers so
/// Yjs in JS decodes integers as JS `Number` (not `BigInt`, which would fail
/// Tiptap's strict `levels.includes(node.attrs.level)` check).
fn json_to_any(value: &JsonValue) -> Any {
    match value {
        JsonValue::Null => Any::Null,
        JsonValue::Bool(b) => Any::Bool(*b),
        JsonValue::Number(n) => Any::Number(Number::try_i64(n.as_f64().unwrap_or(0.0))),
        JsonValue::String(s) => Any::String(Arc::from(s.as_str())),
        JsonValue::Array(arr) => {
            let items: Vec<Any> = arr.iter().map(json_to_any).collect();
            Any::Array(items.into())
        }
        JsonValue::Object(obj) => {
            let mut map = HashMap::with_capacity(obj.len());
            for (k, v) in obj {
                map.insert(k.clone(), json_to_any(v));
            }
            Any::Map(Arc::new(map))
        }
    }
}

fn json_map_to_attrs(map: &JsonMap<String, JsonValue>) -> Attrs {
    let mut attrs = Attrs::with_capacity(map.len());
    for (k, v) in map {
        attrs.insert(Arc::from(k.as_str()), json_to_any(v));
    }
    attrs
}

/// Whether text has characters of two UTF-16 units.
fn is_wide(text: &str) -> bool {
    text.bytes().any(|b| b >= 0xf0)
}

fn parse_marks_json(marks_json: &str) -> FfiResult<Attrs> {
    let val: JsonValue = serde_json::from_str(marks_json)?;
    match val {
        JsonValue::Object(map) => Ok(json_map_to_attrs(&map)),
        _ => Err(FfiError::InvalidJson {
            msg: "expected JSON object for marks".into(),
        }),
    }
}

enum XmlParent {
    Fragment(XmlFragmentRef),
    Element(XmlElementRef),
}

impl XmlParent {
    fn len<T: ReadTxn>(&self, txn: &T) -> u32 {
        match self {
            XmlParent::Fragment(f) => f.len(txn),
            XmlParent::Element(e) => e.len(txn),
        }
    }

    fn get<T: ReadTxn>(&self, txn: &T, index: u32) -> Option<XmlOut> {
        match self {
            XmlParent::Fragment(f) => f.get(txn, index),
            XmlParent::Element(e) => e.get(txn, index),
        }
    }

    fn insert_empty_element(
        &self,
        txn: &mut yrs::TransactionMut,
        index: u32,
        tag: &str,
    ) -> XmlElementRef {
        match self {
            XmlParent::Fragment(f) => f.insert(txn, index, XmlElementPrelim::empty(tag)),
            XmlParent::Element(e) => e.insert(txn, index, XmlElementPrelim::empty(tag)),
        }
    }

    fn insert_empty_text(&self, txn: &mut yrs::TransactionMut, index: u32) -> XmlTextRef {
        match self {
            XmlParent::Fragment(f) => f.insert(txn, index, XmlTextPrelim::new("")),
            XmlParent::Element(e) => e.insert(txn, index, XmlTextPrelim::new("")),
        }
    }

    fn remove_range(&self, txn: &mut yrs::TransactionMut, index: u32, len: u32) {
        match self {
            XmlParent::Fragment(f) => f.remove_range(txn, index, len),
            XmlParent::Element(e) => e.remove_range(txn, index, len),
        }
    }
}

fn resolve_parent<T: ReadTxn>(
    root: &XmlFragmentRef,
    txn: &T,
    path: &[u32],
) -> FfiResult<XmlParent> {
    if path.is_empty() {
        return Ok(XmlParent::Fragment(root.clone()));
    }
    let mut current = XmlParent::Fragment(root.clone());
    for &idx in path {
        let child = current
            .get(txn, idx)
            .ok_or_else(|| yrs_err(format!("xml path index {idx} out of bounds")))?;
        let el = child
            .into_xml_element()
            .filter(|el| !is_hook(el))
            .ok_or_else(|| yrs_err(format!("xml node at index {idx} is not an element")))?;
        current = XmlParent::Element(el);
    }
    Ok(current)
}

fn resolve_xml_out<T: ReadTxn>(root: &XmlFragmentRef, txn: &T, path: &[u32]) -> FfiResult<XmlOut> {
    let (&last, parent_path) = path
        .split_last()
        .ok_or_else(|| yrs_err("xml node path must not be empty"))?;
    let parent = resolve_parent(root, txn, parent_path)?;
    parent
        .get(txn, last)
        .ok_or_else(|| yrs_err(format!("xml path index {last} out of bounds")))
}

fn read_element_attrs<T: ReadTxn>(el: &XmlElementRef, txn: &T) -> JsonMap<String, JsonValue> {
    let mut out = JsonMap::new();
    if let Some(map_ref) = Hook::<MapRef>::from(el.hook().id().clone()).get(txn) {
        for (k, v) in map_ref.iter(txn) {
            match v {
                Out::Any(Any::Buffer(b)) if b.starts_with(yjs::DOC_MARK) => {}
                Out::Any(any) => {
                    out.insert(k.to_string(), any_to_json(&any));
                }
                _ => {}
            }
        }
    }
    out
}

fn set_element_attr_any(
    el: &XmlElementRef,
    txn: &mut yrs::TransactionMut,
    key: &str,
    value: &JsonValue,
) {
    if value.is_null() {
        el.remove_attribute(txn, &key);
    } else if let Some(map_ref) = Hook::<MapRef>::from(el.hook().id().clone()).get(txn) {
        map_ref.insert(txn, key, json_to_any(value));
    }
}

fn read_xml_text_deltas<T: ReadTxn>(text: &XmlTextRef, txn: &T) -> Vec<XmlDeltaJson> {
    let mut deltas = Vec::new();
    for diff in text.diff(txn, YChange::identity) {
        if let Out::Any(Any::String(s)) = diff.insert {
            let attrs = diff.attributes.and_then(|box_attrs| {
                if box_attrs.is_empty() {
                    None
                } else {
                    let mut map = JsonMap::with_capacity(box_attrs.len());
                    for (k, v) in box_attrs.iter() {
                        map.insert(k.to_string(), any_to_json(v));
                    }
                    Some(map)
                }
            });
            deltas.push(XmlDeltaJson {
                insert: s.to_string(),
                attrs,
            });
        }
    }
    deltas
}

/// The XML nodes in `parent` with their places. The iterator of `yrs` stops at anything else.
fn children<'a, P: AsRef<Branch>, T: ReadTxn>(
    parent: &P,
    txn: &'a T,
) -> impl Iterator<Item = (u32, XmlOut)> + use<'a, P, T> {
    ArrayRef::from(BranchPtr::from(parent.as_ref()))
        .iter(txn)
        .zip(0..)
        .filter_map(|(value, i)| Some((i, XmlOut::try_from(value).ok()?)))
}

/// Whether this stands for a `Y.XmlHook`, which only the peers that wrote it can show.
fn is_hook(el: &XmlElementRef) -> bool {
    el.tag().starts_with(yjs::HOOK_TAG)
}

fn read_xml_node<T: ReadTxn>(node: XmlOut, txn: &T) -> Option<XmlNodeJson> {
    match node {
        XmlOut::Element(el) if is_hook(&el) => None,
        XmlOut::Element(el) => {
            let tag = el.tag().to_string();
            let attrs = read_element_attrs(&el, txn);
            let children = children(&el, txn)
                .filter_map(|(_, child)| read_xml_node(child, txn))
                .collect();
            Some(XmlNodeJson::Element {
                tag,
                attrs,
                children,
            })
        }
        XmlOut::Text(text) => Some(XmlNodeJson::Text {
            deltas: read_xml_text_deltas(&text, txn),
        }),
        XmlOut::Fragment(_) => None,
    }
}

fn insert_xml_node(
    parent: &XmlParent,
    txn: &mut yrs::TransactionMut,
    index: u32,
    node: &XmlNodeJson,
) {
    match node {
        XmlNodeJson::Element {
            tag,
            attrs,
            children,
        } => {
            let el = parent.insert_empty_element(txn, index, tag);
            for (k, v) in attrs {
                set_element_attr_any(&el, txn, k, v);
            }
            let el_parent = XmlParent::Element(el);
            for (i, child) in children.iter().enumerate() {
                insert_xml_node(&el_parent, txn, i as u32, child);
            }
        }
        XmlNodeJson::Text { deltas } => {
            let text = parent.insert_empty_text(txn, index);
            let mut offset = 0u32;
            for delta in deltas {
                if delta.insert.is_empty() {
                    continue;
                }
                let attrs = delta
                    .attrs
                    .as_ref()
                    .map(json_map_to_attrs)
                    .unwrap_or_default();
                text.insert_with_attributes(txn, offset, &delta.insert, attrs);
                offset += delta.insert.encode_utf16().count() as u32;
            }
        }
    }
}

fn parse_nodes_json(nodes_json: &str) -> FfiResult<Vec<XmlNodeJson>> {
    let value: JsonValue = serde_json::from_str(nodes_json)?;
    if value.is_array() {
        Ok(serde_json::from_value(value)?)
    } else {
        Ok(vec![serde_json::from_value(value)?])
    }
}

fn block_plain_text<T: ReadTxn>(el: &XmlElementRef, txn: &T) -> String {
    let mut out = String::new();
    for (_, child) in children(el, txn) {
        match child {
            XmlOut::Text(t) => {
                for diff in t.diff(txn, YChange::identity) {
                    if let Out::Any(Any::String(s)) = diff.insert {
                        out.push_str(&s);
                    }
                }
            }
            XmlOut::Element(sub) if is_hook(&sub) => {}
            XmlOut::Element(sub) => {
                out.push_str(&block_plain_text(&sub, txn));
            }
            XmlOut::Fragment(_) => {}
        }
    }
    out
}

fn collect_plain_text_lines<T: ReadTxn>(el: &XmlElementRef, txn: &T, lines: &mut Vec<String>) {
    if is_hook(el) {
        return;
    }
    let has_child_elements = children(el, txn)
        .any(|(_, c)| matches!(c, XmlOut::Element(el) if !is_hook(&el)));
    if !has_child_elements {
        let trimmed = block_plain_text(el, txn).trim().to_string();
        if !trimmed.is_empty() {
            lines.push(trimmed);
        }
        return;
    }
    for (_, child) in children(el, txn) {
        if let XmlOut::Element(sub) = child {
            collect_plain_text_lines(&sub, txn, lines);
        }
    }
}

fn sticky_index_to_json(sticky: &StickyIndex) -> RelPosJson {
    let assoc = match sticky.assoc {
        Assoc::After => 0,
        Assoc::Before => -1,
    };
    match sticky.scope() {
        IndexScope::Relative(id) => RelPosJson {
            r#type: None,
            tname: None,
            item: Some(RelIdJson {
                client: id.client.get(),
                clock: id.clock,
            }),
            assoc,
        },
        IndexScope::Nested(id) => RelPosJson {
            r#type: Some(RelIdJson {
                client: id.client.get(),
                clock: id.clock,
            }),
            tname: None,
            item: None,
            assoc,
        },
        IndexScope::Root(name) => RelPosJson {
            r#type: None,
            tname: Some(name.to_string()),
            item: None,
            assoc,
        },
    }
}

fn json_to_sticky_index(pos: RelPosJson) -> Option<StickyIndex> {
    let assoc = if pos.assoc < 0 {
        Assoc::Before
    } else {
        Assoc::After
    };
    // A longer client id is of no document, and `yrs` would cut it off.
    let id = |id: RelIdJson| u32::try_from(id.client).ok().map(|c| ID::new(ClientID::new(c.into()), id.clock));
    let scope = if let Some(item) = pos.item {
        IndexScope::Relative(id(item)?)
    } else if let Some(ty) = pos.r#type {
        IndexScope::Nested(id(ty)?)
    } else {
        let tname = pos.tname?;
        IndexScope::Root(Arc::from(tname.as_str()))
    };
    Some(StickyIndex::new(scope, assoc))
}

fn find_child_index<T: ReadTxn>(
    parent: &XmlOut,
    child_id: &BranchID,
    txn: &T,
) -> Option<u32> {
    children(parent, txn).find(|(_, c)| &c.id() == child_id).map(|(i, _)| i)
}

fn path_inside_fragment<T: ReadTxn>(
    root: &XmlFragmentRef,
    mut current: XmlOut,
    txn: &T,
) -> Option<Vec<u32>> {
    let root_id = root.hook().id().clone();
    let mut rev_path = Vec::new();
    while current.id() != root_id {
        let parent = match &current {
            XmlOut::Element(e) => e.parent()?,
            XmlOut::Text(t) => t.parent()?,
            XmlOut::Fragment(f) => f.parent()?,
        };
        let idx = find_child_index(&parent, &current.id(), txn)?;
        rev_path.push(idx);
        current = parent;
    }
    rev_path.reverse();
    Some(rev_path)
}

struct State {
    doc: Doc,
    /// An update with what waits for other updates, or empty.
    waiting: Vec<u8>,
    /// Whether `doc` has blocks in another form than that of Yjs.
    special: bool,
    has: Has,
    /// The clocks of `doc`, since a state vector of `yrs` is a new map each
    /// time. That of its own client is right unless `edited`.
    clocks: HashMap<u32, u32>,
    edited: bool,
}

/// What a text in the document can have, so that others need no search for it.
#[derive(Clone, Copy, Default)]
struct Has {
    /// Characters of two UTF-16 units.
    wide: bool,
    /// Values between its characters.
    values: bool,
}

/// A `yrs::Doc` holding named text and XML fragment fields. Text indexes count
/// UTF-16 code units, matching Yjs in JS and native string indexes in
/// Swift/Kotlin; an index inside a character means the end of it. Every edit
/// returns the v1 binary update to send to other replicas (or append as a
/// `CrdtUpdate` on a `yrs` CRDT field).
#[derive(uniffi::Object)]
pub struct YrsDocument {
    state: Mutex<State>,
}

impl YrsDocument {
    fn with_options(options: Options) -> Self {
        let options = Options {
            offset_kind: OffsetKind::Utf16,
            ..options
        };
        Self {
            state: Mutex::new(State {
                doc: Doc::with_options(options),
                waiting: Vec::new(),
                special: false,
                has: Has::default(),
                clocks: HashMap::new(),
                edited: false,
            }),
        }
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        // A poisoned yrs doc is still structurally valid: edits are applied
        // inside a transaction that commits on drop.
        self.state.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// Run `f` in a transaction. `adds` is what it can add to the text.
    fn edit(
        &self,
        field: &str,
        adds: &str,
        f: impl FnOnce(&yrs::TextRef, &mut yrs::TransactionMut, Has),
    ) -> Vec<u8> {
        let mut state = self.lock();
        let text = state.doc.get_or_insert_text(field);
        let mut txn = state.doc.transact_mut();
        f(&text, &mut txn, state.has);
        let update = txn.encode_update_v1();
        drop(txn);
        state.edited = true;
        state.has.wide |= is_wide(adds);
        update
    }

    fn edit_xml(
        &self,
        field: &str,
        adds: &str,
        f: impl FnOnce(&XmlFragmentRef, &mut yrs::TransactionMut, Has) -> FfiResult<()>,
    ) -> FfiResult<Vec<u8>> {
        let mut state = self.lock();
        let fragment = state.doc.get_or_insert_xml_fragment(field);
        let mut txn = state.doc.transact_mut();
        f(&fragment, &mut txn, state.has)?;
        let update = txn.encode_update_v1();
        drop(txn);
        state.edited = true;
        // JSON can also escape such characters.
        state.has.wide |= is_wide(adds) || adds.contains("\\u");
        Ok(update)
    }
}

impl State {
    /// An update from `yrs` as Yjs has it.
    fn plain(&self, update: Vec<u8>) -> Vec<u8> {
        if !self.special {
            return update;
        }
        YjsUpdate::read(&update).map(|u| u.write(Form::Yjs)).unwrap_or(update)
    }
}

/// `index` and the end of `len` units from there, both in the text. One inside
/// a character of two units (`wide`) moves to the end of the character.
fn clamp<T: ReadTxn>(text: &impl Text, txn: &T, wide: bool, index: u32, len: u32) -> (u32, u32) {
    let total = text.len(txn);
    let mut at = index.min(total);
    let mut first = None;
    if wide && at < total && (at > 0 || len > 0) {
        let mut start = 0;
        for diff in text.diff(txn, YChange::identity) {
            let run = match &diff.insert {
                Out::Any(Any::String(s)) => s,
                _ => " ",
            };
            // From the place found before, so that each text is read once.
            let (mut byte, mut unit) = (0, start);
            loop {
                let (end, units) = yjs::byte_at(&run[byte..], at - unit);
                (byte, unit) = (byte + end, unit + units);
                if unit < at || (unit == at && byte == run.len()) {
                    break;
                }
                at = unit;
                if let Some(first) = first {
                    return (first, at);
                }
                if len == 0 {
                    return (at, at);
                }
                first = Some(at);
                at = at.saturating_add(len).min(total);
            }
            start = unit;
        }
    }
    let first = first.unwrap_or(at);
    (first, first.saturating_add(len).min(total))
}

/// Delete `len` units from `index` on, which are in the text.
fn remove<T: Text + SharedRef>(text: &T, txn: &mut yrs::TransactionMut, values: bool, index: u32, len: u32) {
    // The text of `yrs` panics when it does not find `len` characters to delete.
    let units = |diff: yrs::types::text::Diff<YChange>| match diff.insert {
        Out::Any(Any::String(s)) => yjs::byte_at(&s, u32::MAX).1,
        _ => 1,
    };
    if values && text.diff(txn, YChange::identity).into_iter().map(units).sum::<u32>() < text.len(txn) {
        if let Some(all) = Hook::<ArrayRef>::from(text.hook().id().clone()).get(txn) {
            all.remove_range(txn, index, len);
        }
    } else {
        text.remove_range(txn, index, len);
    }
}

#[uniffi::export]
impl YrsDocument {
    /// Empty document.
    #[uniffi::constructor]
    pub fn new() -> Arc<Self> {
        Arc::new(Self::with_options(Options::default()))
    }

    /// Document initialized from a v1 update (e.g. a stored checkpoint).
    #[uniffi::constructor]
    pub fn from_update(update: Vec<u8>) -> FfiResult<Arc<Self>> {
        let doc = Self::new();
        doc.apply_update(update)?;
        Ok(doc)
    }

    /// This document's Yjs client ID (used in awareness payloads).
    pub fn client_id(&self) -> u64 {
        self.lock().doc.client_id().get()
    }

    /// Apply a remote v1 update (idempotent, commutative).
    pub fn apply_update(&self, update: Vec<u8>) -> FfiResult<()> {
        // What needs updates that are not here yet waits for them. (Not in the doc
        // comment: UniFFI counts it into the checksum of the function, and apps
        // refuse a library whose checksums are not those of their bindings.)
        let mut state = self.lock();
        let state = &mut *state;
        let mut txn = state.doc.transact_mut();
        if std::mem::take(&mut state.edited) {
            let own = txn.doc().client_id();
            state.clocks.insert(own.get() as u32, txn.state_vector().get(&own));
        }
        let clock = |client| state.clocks.get(&client).copied().unwrap_or(0);
        let is_type = |id: Id| {
            let id = ID::new(ClientID::new(id.client.into()), id.clock);
            BranchID::Nested(id).get_branch(&txn).is_some()
        };
        let mut clocks = Vec::new();
        let ready = match state.waiting.is_empty() {
            true => yjs::is_ready(&update, &mut clocks, clock, is_type).map_err(yrs_err)?,
            false => None,
        };
        let (has, now, later) = if let Some(has) = ready {
            (has, None, Vec::new())
        } else {
            let read = YjsUpdate::read(&update).map_err(yrs_err)?;
            read.check_json().map_err(yrs_err)?;
            let has = read.has;
            if has.depth > yjs::MAX_DEPTH {
                return Err(yrs_err("a value is nested too deep"));
            }
            let held = if state.waiting.is_empty() { &[0, 0][..] } else { &state.waiting };
            let plan = yjs::plan(read, YjsUpdate::read(held).map_err(yrs_err)?, clock, is_type);
            clocks = plan.clocks;
            (has, plan.now, plan.later)
        };
        let now = Update::decode_v1(now.as_deref().unwrap_or(&update)).map_err(yrs_err)?;
        txn.apply_update(now).map_err(yrs_err)?;
        state.waiting = later;
        state.clocks.extend(clocks.iter().map(|id| (id.client, id.clock)));
        state.special |= has.special;
        state.has.wide |= has.wide;
        state.has.values |= has.values;
        Ok(())
    }

    /// Full document state as one v1 update.
    pub fn encode_state_as_update(&self) -> Vec<u8> {
        let state = self.lock();
        let txn = state.doc.transact();
        let full = txn.encode_state_as_update_v1(&StateVector::default());
        if state.waiting.is_empty() {
            return state.plain(full);
        }
        let clocks = txn.state_vector();
        let clock = |client: u32| clocks.get(&ClientID::new(client.into()));
        yjs::add_waiting(&full, &state.waiting, clock).unwrap_or(full)
    }

    /// v1-encoded state vector (send to a peer to request a diff).
    pub fn encode_state_vector(&self) -> Vec<u8> {
        use yrs::updates::encoder::Encode;
        let state = self.lock();
        let txn = state.doc.transact();
        txn.state_vector().encode_v1()
    }

    /// Changes a peer with `remote_state_vector` is missing, as a v1 update.
    pub fn encode_diff(&self, remote_state_vector: Vec<u8>) -> FfiResult<Vec<u8>> {
        let mut sv = StateVector::default();
        for id in yjs::read_state_vector(&remote_state_vector).map_err(yrs_err)? {
            sv.set_max(ClientID::new(id.client.into()), id.clock);
        }
        let state = self.lock();
        let txn = state.doc.transact();
        Ok(state.plain(txn.encode_diff_v1(&sv)))
    }

    // -----------------------------------------------------------------------
    // Plain Y.Text operations
    // -----------------------------------------------------------------------

    /// Current contents of text field `field` (empty if never written).
    pub fn get_text(&self, field: String) -> String {
        let state = self.lock();
        let text = state.doc.get_or_insert_text(field.as_str());
        let txn = state.doc.transact();
        text.get_string(&txn)
    }

    /// Replace the whole text of `field`. Returns the v1 update.
    pub fn set_text(&self, field: String, value: String) -> Vec<u8> {
        self.edit(&field, &value, |text, txn, has| {
            let len = text.len(txn);
            if len > 0 {
                remove(text, txn, has.values, 0, len);
            }
            if !value.is_empty() {
                text.insert(txn, 0, &value);
            }
        })
    }

    /// Insert `chunk` at UTF-16 `index` (clamped to the text length).
    /// Returns the v1 update.
    pub fn insert_text(&self, field: String, index: u32, chunk: String) -> Vec<u8> {
        self.edit(&field, &chunk, |text, txn, has| {
            let (index, _) = clamp(text, txn, has.wide, index, 0);
            text.insert(txn, index, &chunk);
        })
    }

    /// Delete `len` UTF-16 units starting at `index` (clamped to the text).
    /// Returns the v1 update.
    pub fn delete_text(&self, field: String, index: u32, len: u32) -> Vec<u8> {
        self.edit(&field, "", |text, txn, has| {
            let (index, end) = clamp(text, txn, has.wide, index, len);
            if end > index {
                remove(text, txn, has.values, index, end - index);
            }
        })
    }

    // -----------------------------------------------------------------------
    // Rich-text Y.XmlFragment operations (Tiptap / ProseMirror compatible)
    // -----------------------------------------------------------------------

    /// Read the children of `XmlFragment(field)` as JSON:
    /// `[{"kind":"element","tag":"paragraph","attrs":{},"children":[{"kind":"text","deltas":[{"insert":"hi","attrs":{"bold":{}}}]}]}]`.
    pub fn get_xml_fragment_json(&self, field: String) -> FfiResult<String> {
        let state = self.lock();
        let fragment = state.doc.get_or_insert_xml_fragment(field.as_str());
        let txn = state.doc.transact();
        let nodes: Vec<XmlNodeJson> = children(&fragment, &txn)
            .filter_map(|(_, child)| read_xml_node(child, &txn))
            .collect();
        Ok(serde_json::to_string(&nodes)?)
    }

    /// Plain text of `XmlFragment(field)`, one leaf block per line (matching `bodyPlainText`).
    pub fn get_xml_fragment_plain_text(&self, field: String) -> String {
        let state = self.lock();
        let fragment = state.doc.get_or_insert_xml_fragment(field.as_str());
        let txn = state.doc.transact();
        let mut lines = Vec::new();
        for (_, child) in children(&fragment, &txn) {
            if let XmlOut::Element(el) = child {
                collect_plain_text_lines(&el, &txn, &mut lines);
            }
        }
        lines.join("\n")
    }

    /// Insert one or more XML nodes (JSON object or array) at `index` inside the
    /// fragment (`parent_path = []`) or element at `parent_path`. Returns the v1 update.
    pub fn xml_insert_nodes_json(
        &self,
        field: String,
        parent_path: Vec<u32>,
        index: u32,
        nodes_json: String,
    ) -> FfiResult<Vec<u8>> {
        let nodes = parse_nodes_json(&nodes_json)?;
        self.edit_xml(&field, &nodes_json, |fragment, txn, _| {
            let parent = resolve_parent(fragment, txn, &parent_path)?;
            for (at, node) in (index.min(parent.len(txn))..).zip(nodes.iter()) {
                insert_xml_node(&parent, txn, at, node);
            }
            Ok(())
        })
    }

    /// Delete `len` children starting at `index` inside `parent_path` (clamped).
    /// Returns the v1 update.
    pub fn xml_delete_children(
        &self,
        field: String,
        parent_path: Vec<u32>,
        index: u32,
        len: u32,
    ) -> FfiResult<Vec<u8>> {
        self.edit_xml(&field, "", |fragment, txn, _| {
            let parent = resolve_parent(fragment, txn, &parent_path)?;
            let total = parent.len(txn);
            let index = index.min(total);
            let len = len.min(total - index);
            if len > 0 {
                parent.remove_range(txn, index, len);
            }
            Ok(())
        })
    }

    /// Set or remove (`value_json = "null"`) a typed attribute on the `XmlElement`
    /// at `path`. Returns the v1 update.
    pub fn xml_set_element_attr(
        &self,
        field: String,
        path: Vec<u32>,
        key: String,
        value_json: String,
    ) -> FfiResult<Vec<u8>> {
        let value: JsonValue = serde_json::from_str(&value_json)?;
        self.edit_xml(&field, "", |fragment, txn, _| {
            let el = resolve_xml_out(fragment, txn, &path)?
                .into_xml_element()
                .filter(|el| !is_hook(el))
                .ok_or_else(|| yrs_err("target xml node is not an element"))?;
            set_element_attr_any(&el, txn, &key, &value);
            Ok(())
        })
    }

    /// Insert `chunk` at UTF-16 `index` in the `XmlText` at `path`.
    /// When `marks_json` is `Some`, applies those exact formatting attributes
    /// (e.g. `{"bold":{}}`, or `{}` for plain text). When `None`, inherits
    /// adjacent formatting. Returns the v1 update.
    pub fn xml_text_insert(
        &self,
        field: String,
        path: Vec<u32>,
        index: u32,
        chunk: String,
        marks_json: Option<String>,
    ) -> FfiResult<Vec<u8>> {
        let marks = match marks_json {
            Some(ref s) => Some(parse_marks_json(s)?),
            None => None,
        };
        self.edit_xml(&field, &chunk, |fragment, txn, has| {
            let text = resolve_xml_out(fragment, txn, &path)?
                .into_xml_text()
                .ok_or_else(|| yrs_err("target xml node is not an XmlText"))?;
            let (index, _) = clamp(&text, txn, has.wide, index, 0);
            if let Some(attrs) = marks {
                text.insert_with_attributes(txn, index, &chunk, attrs);
            } else {
                text.insert(txn, index, &chunk);
            }
            Ok(())
        })
    }

    /// Delete `len` UTF-16 code units starting at `index` in the `XmlText` at
    /// `path` (clamped). Returns the v1 update.
    pub fn xml_text_delete(
        &self,
        field: String,
        path: Vec<u32>,
        index: u32,
        len: u32,
    ) -> FfiResult<Vec<u8>> {
        self.edit_xml(&field, "", |fragment, txn, has| {
            let text = resolve_xml_out(fragment, txn, &path)?
                .into_xml_text()
                .ok_or_else(|| yrs_err("target xml node is not an XmlText"))?;
            let (index, end) = clamp(&text, txn, has.wide, index, len);
            if end > index {
                remove(&text, txn, has.values, index, end - index);
            }
            Ok(())
        })
    }

    /// Apply or remove (`null` value) formatting marks on `[index, index + len)`
    /// in the `XmlText` at `path` (e.g. `{"bold":{}}` or `{"bold":null}`).
    /// Returns the v1 update.
    pub fn xml_text_format(
        &self,
        field: String,
        path: Vec<u32>,
        index: u32,
        len: u32,
        marks_json: String,
    ) -> FfiResult<Vec<u8>> {
        let attrs = parse_marks_json(&marks_json)?;
        self.edit_xml(&field, "", |fragment, txn, has| {
            let text = resolve_xml_out(fragment, txn, &path)?
                .into_xml_text()
                .ok_or_else(|| yrs_err("target xml node is not an XmlText"))?;
            let (index, end) = clamp(&text, txn, has.wide, index, len);
            if end > index {
                text.format(txn, index, end - index, attrs);
            }
            Ok(())
        })
    }

    /// Replace all children of `XmlFragment(field)` with `nodes_json` in one
    /// transaction. Returns the v1 update.
    pub fn xml_replace_fragment_json(
        &self,
        field: String,
        nodes_json: String,
    ) -> FfiResult<Vec<u8>> {
        let nodes = parse_nodes_json(&nodes_json)?;
        self.edit_xml(&field, &nodes_json, |fragment, txn, _| {
            let len = fragment.len(txn);
            if len > 0 {
                fragment.remove_range(txn, 0, len);
            }
            let parent = XmlParent::Fragment(fragment.clone());
            for (i, node) in nodes.iter().enumerate() {
                insert_xml_node(&parent, txn, i as u32, node);
            }
            Ok(())
        })
    }

    /// Encode a Yjs relative position (`relativePositionToJSON`) at `index` inside
    /// the node at `path` (`[]` = fragment root) for live cursor awareness.
    pub fn xml_relative_position_json(
        &self,
        field: String,
        path: Vec<u32>,
        index: u32,
        assoc: i8,
    ) -> FfiResult<Option<String>> {
        let state = self.lock();
        let fragment = state.doc.get_or_insert_xml_fragment(field.as_str());
        let txn = state.doc.transact();
        let assoc = if assoc < 0 {
            Assoc::Before
        } else {
            Assoc::After
        };
        // At the end there is nothing to be before.
        let at = |len: u32| {
            let index = index.min(len);
            (index, if index == len { Assoc::Before } else { assoc })
        };
        let sticky = if path.is_empty() {
            let (index, assoc) = at(fragment.len(&txn));
            fragment.sticky_index(&txn, index, assoc)
        } else {
            match resolve_xml_out(&fragment, &txn, &path)? {
                XmlOut::Text(text) => {
                    let (index, assoc) = at(text.len(&txn));
                    text.sticky_index(&txn, index, assoc)
                }
                XmlOut::Element(el) => {
                    let (index, assoc) = at(el.len(&txn));
                    el.sticky_index(&txn, index, assoc)
                }
                XmlOut::Fragment(f) => {
                    let (index, assoc) = at(f.len(&txn));
                    f.sticky_index(&txn, index, assoc)
                }
            }
        };
        match sticky {
            Some(s) => Ok(Some(serde_json::to_string(&sticky_index_to_json(&s))?)),
            None => Ok(None),
        }
    }

    /// Resolve a Yjs relative position JSON (`relativePositionToJSON`) into
    /// `{"path":[...],"index":u32,"isText":bool}` inside `XmlFragment(field)`.
    /// Returns `None` if the position is deleted or outside the fragment.
    pub fn xml_resolve_relative_position_json(
        &self,
        field: String,
        rel_pos_json: String,
    ) -> FfiResult<Option<String>> {
        let parsed: RelPosJson = serde_json::from_str(&rel_pos_json)?;
        let Some(sticky) = json_to_sticky_index(parsed) else {
            return Ok(None);
        };
        let state = self.lock();
        let fragment = state.doc.get_or_insert_xml_fragment(field.as_str());
        let txn = state.doc.transact();
        let Some(offset) = sticky.get_offset(&txn) else {
            return Ok(None);
        };
        let Ok(target) = XmlOut::try_from(offset.branch) else {
            return Ok(None);
        };
        let is_text = matches!(target, XmlOut::Text(_));
        let Some(path) = path_inside_fragment(&fragment, target, &txn) else {
            return Ok(None);
        };
        Ok(Some(serde_json::to_string(&ResolvedPosJson {
            path,
            index: offset.index,
            is_text,
        })?))
    }
}
