#![no_main]

use libfuzzer_sys::fuzz_target;
use syncbase_core::codec::BinReader;
use syncbase_core::wire::{decode_wire, encode_wire, SBW1_MAGIC};
use syncbase_core::{
    merge_builtin_crdt, CrdtFieldState, ManifestV2, MigrationIR, RowState, SchemaIR, Value,
};

fuzz_target!(|data: &[u8]| {
    if data.is_empty() {
        return;
    }
    let mode = data[0] % 5;
    let payload = &data[1..];
    match mode {
        0 => {
            // SBW1 binary wire frame (prepend magic so libFuzzer explores deep tags).
            let mut frame = Vec::with_capacity(4 + payload.len());
            frame.extend_from_slice(&SBW1_MAGIC);
            frame.extend_from_slice(payload);
            if let Ok(val) = decode_wire(&frame) {
                let reencoded = encode_wire(&val);
                let _ = decode_wire(&reencoded);
            }
            let _ = decode_wire(payload);
        }
        1 => {
            // RowState, CrdtFieldState, Value binary codecs.
            let mut r = BinReader::new(payload);
            let _ = RowState::decode(&mut r);
            let mut r = BinReader::new(payload);
            let _ = CrdtFieldState::decode(&mut r);
            let mut r = BinReader::new(payload);
            let _ = Value::decode(&mut r);
        }
        2 => {
            // Built-in CRDT binary codecs (pn_counter, lww_set, fractional_order).
            let mid = payload.len() / 2;
            let parts = [payload[..mid].to_vec(), payload[mid..].to_vec()];
            for codec in ["pn_counter", "lww_set", "fractional_order"] {
                let _ = merge_builtin_crdt(codec, &parts);
            }
        }
        3 => {
            // ManifestV2 JSON parser.
            let _ = ManifestV2::from_json(payload);
        }
        _ => {
            // SchemaIR and MigrationIR JSON parsers.
            let _ = serde_json::from_slice::<SchemaIR>(payload);
            let _ = serde_json::from_slice::<MigrationIR>(payload);
        }
    }
});
