//! Comparison-only ABI. Inputs and output are disjoint buffers owned by the runner.
use binding::YrsDocument;

#[allow(dead_code)]
enum FfiError {
    Yrs { msg: String },
    InvalidJson { msg: String },
}
type FfiResult<T> = Result<T, FfiError>;
impl From<serde_json::Error> for FfiError {
    fn from(e: serde_json::Error) -> Self {
        Self::InvalidJson { msg: e.to_string() }
    }
}

#[allow(dead_code)]
mod binding {
    include!(concat!(env!("OUT_DIR"), "/binding.rs"));
    pub fn with_id(client_id: u32) -> YrsDocument {
        YrsDocument {
            doc: Mutex::new(Doc::with_options(Options {
                client_id: client_id.into(),
                offset_kind: OffsetKind::Utf16,
                ..Default::default()
            })),
        }
    }
}

#[no_mangle]
pub fn buffer(n: usize) -> *mut u8 {
    Box::into_raw(vec![0; n].into_boxed_slice()).cast()
}

#[no_mangle]
pub fn open(client_id: u32) -> u64 {
    Box::into_raw(Box::new(binding::with_id(client_id))) as u64
}

#[no_mangle]
pub unsafe fn close(handle: u64) {
    drop(Box::from_raw(handle as *mut YrsDocument));
}

fn run(doc: &YrsDocument, op: u32, index: u32, len: u32, mut data: &[u8]) -> Option<Vec<u8>> {
    let body = "body".to_owned();
    let xml = "xml".to_owned();
    let string = || String::from_utf8(data.to_vec()).ok();
    match op {
        0 => {
            let mut inputs = Vec::new();
            while !data.is_empty() {
                let n = u32::from_le_bytes(data.get(..4)?.try_into().ok()?) as usize;
                data = &data[4..];
                inputs.push(data.get(..n)?);
                data = &data[n..];
            }
            yrs::merge_updates_v1(inputs).ok()
        }
        1 => {
            doc.apply_update(data.to_vec()).ok()?;
            Some(vec![])
        }
        2 => Some(doc.encode_state_as_update()),
        3 => Some(doc.encode_state_vector()),
        4 => doc.encode_diff(data.to_vec()).ok(),
        5 => Some(doc.get_text(body).into_bytes()),
        6 => Some(doc.insert_text(body, index, string()?)),
        7 => Some(doc.delete_text(body, index, len)),
        8 => Some(doc.set_text(body, string()?)),
        9 => Some(doc.get_xml_fragment_json(xml).ok()?.into_bytes()),
        10 => Some(doc.get_xml_fragment_plain_text(xml).into_bytes()),
        11 => Some(
            doc.xml_relative_position_json(
                xml,
                serde_json::from_slice(data).ok()?,
                index,
                len as i8,
            )
            .ok()?
            .unwrap_or_default()
            .into_bytes(),
        ),
        12 => Some(
            doc.xml_resolve_relative_position_json(xml, string()?)
                .ok()?
                .unwrap_or_default()
                .into_bytes(),
        ),
        13 => doc.xml_replace_fragment_json(xml, string()?).ok(),
        14 => doc
            .xml_text_delete(xml, serde_json::from_slice(data).ok()?, index, len)
            .ok(),
        15 => doc
            .xml_delete_children(xml, serde_json::from_slice(data).ok()?, index, len)
            .ok(),
        16..=19 => {
            let args: Vec<String> = serde_json::from_slice(data).ok()?;
            let path = serde_json::from_str(args.first()?).ok()?;
            let arg = args.get(1)?.clone();
            match op {
                16 => doc.xml_insert_nodes_json(xml, path, index, arg),
                17 => doc.xml_set_element_attr(xml, path, arg, args.get(2)?.clone()),
                18 => doc.xml_text_insert(xml, path, index, arg, args.get(2).cloned()),
                _ => doc.xml_text_format(xml, path, index, len, arg),
            }
            .ok()
        }
        _ => None,
    }
}

#[no_mangle]
pub unsafe fn call(
    handle: u64,
    op: u32,
    index: u32,
    len: u32,
    ptr: *const u8,
    size: usize,
    out: *mut u8,
    cap: usize,
) -> i32 {
    let input = std::slice::from_raw_parts(ptr, size);
    let Some(result) = run(&*(handle as *const YrsDocument), op, index, len, input) else {
        return -1;
    };
    if result.len() > cap {
        return -2;
    }
    std::ptr::copy_nonoverlapping(result.as_ptr(), out, result.len());
    result.len() as i32
}
