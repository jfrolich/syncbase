//! Comparison-only ABI. Inputs and output are disjoint buffers owned by the runner.
use yrs::updates::{decoder::Decode, encoder::Encode};
use yrs::{Doc, GetString, OffsetKind, Options, ReadTxn, StateVector, Text, Transact, Update};

#[no_mangle]
pub fn buffer(n: usize) -> *mut u8 {
    Box::into_raw(vec![0; n].into_boxed_slice()).cast()
}

#[no_mangle]
pub fn open(client_id: u32) -> u64 {
    Box::into_raw(Box::new(Doc::with_options(Options {
        client_id: client_id.into(),
        offset_kind: OffsetKind::Utf16,
        ..Default::default()
    }))) as u64
}

#[no_mangle]
pub unsafe fn close(handle: u64) {
    drop(Box::from_raw(handle as *mut Doc));
}

fn run(doc: &Doc, op: u32, index: u32, len: u32, mut data: &[u8]) -> Option<Vec<u8>> {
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
            let update = Update::decode_v1(data).ok()?;
            doc.transact_mut().apply_update(update).ok()?;
            Some(vec![])
        }
        2 => Some(
            doc.transact()
                .encode_state_as_update_v1(&StateVector::default()),
        ),
        3 => Some(doc.transact().state_vector().encode_v1()),
        4 => Some(
            doc.transact()
                .encode_diff_v1(&StateVector::decode_v1(data).ok()?),
        ),
        5 => {
            let text = doc.get_or_insert_text("body");
            Some(text.get_string(&doc.transact()).into_bytes())
        }
        6..=8 => {
            let text = doc.get_or_insert_text("body");
            let mut txn = doc.transact_mut();
            let total = text.len(&txn);
            let index = if op == 8 { 0 } else { index.min(total) };
            let len = if op == 8 {
                total
            } else {
                len.min(total - index)
            };
            if op != 6 && len > 0 {
                text.remove_range(&mut txn, index, len);
            }
            if op != 7 && !data.is_empty() {
                text.insert(&mut txn, index, std::str::from_utf8(data).ok()?);
            }
            Some(txn.encode_update_v1())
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
    let Some(result) = run(&*(handle as *const Doc), op, index, len, input) else {
        return -1;
    };
    if result.len() > cap {
        return -2;
    }
    std::ptr::copy_nonoverlapping(result.as_ptr(), out, result.len());
    result.len() as i32
}
