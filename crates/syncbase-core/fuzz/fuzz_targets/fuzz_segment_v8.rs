#![no_main]

use std::collections::BTreeMap;

use libfuzzer_sys::fuzz_target;
use syncbase_core::segment::TRAILER_LEN;
use syncbase_core::{
    FieldEntry, FieldSchema, FieldType, FieldValue, LoadStrategy, MemoryObjectStore, ModelSchema,
    ObjectStore, RowKey, RowState, SchemaDescriptor, SegmentBuilder, SegmentFooter, SegmentReader,
    Value, SEGMENT_VERSION,
};

fn seed_segment() -> Vec<u8> {
    let mut schema = SchemaDescriptor::new();
    schema.add_model(ModelSchema {
        name: "Issue".into(),
        load_strategy: LoadStrategy::Partial,
        fields: vec![
            FieldSchema {
                name: "title".into(),
                field_type: FieldType::String,
                indexed: false,
                lazy: false,
                crdt_codec: None,
                full_text: true,
            },
            FieldSchema {
                name: "teamId".into(),
                field_type: FieldType::String,
                indexed: true,
                lazy: false,
                crdt_codec: None,
                full_text: false,
            },
        ],
        indexes: vec![],
        allowed_sync_group_prefixes: vec![],
    });
    let mut rows = BTreeMap::new();
    for i in 0..4u64 {
        let mut r = RowState::default();
        r.fields.insert(
            "title".into(),
            FieldEntry {
                seq: i + 1,
                value: FieldValue::Scalar(Value::String(format!("issue-{i}"))),
            },
        );
        r.fields.insert(
            "teamId".into(),
            FieldEntry {
                seq: i + 1,
                value: FieldValue::Scalar(Value::String("eng".into())),
            },
        );
        r.sync_groups.insert("team:eng".into());
        rows.insert(RowKey::new("Issue", format!("row-{i:04}")), r);
    }
    SegmentBuilder::new(128).build("fuzz-seg", 0, &rows, &schema).0
}

fn read_all(bytes: &[u8]) {
    let store = MemoryObjectStore::new();
    let _ = store.put("seg", bytes.to_vec());
    if let Ok(footer) = SegmentReader::read_footer(&store, "seg") {
        for b in &footer.data_blocks {
            let _ = SegmentReader::read_data_block(&store, "seg", b, footer.version);
        }
        let _ = SegmentReader::get(&store, "seg", &footer, &RowKey::new("Issue", "row-0001"));
    }
}

fuzz_target!(|data: &[u8]| {
    if data.is_empty() {
        return;
    }
    let mode = data[0] % 4;
    let payload = &data[1..];
    match mode {
        0 => {
            // Raw untrusted segment bytes.
            read_all(payload);
        }
        1 => {
            // Raw footer / data-block decoders directly (bypassing CRC checks to explore inner parsers).
            let _ = SegmentFooter::decode(payload);
            let crc = crc32fast::hash(payload);
            let _ = SegmentReader::decode_data_block_with_doc_ids(payload, crc, false, SEGMENT_VERSION);
            let _ = SegmentReader::decode_data_block_with_doc_ids(payload, crc, true, SEGMENT_VERSION);
        }
        2 => {
            // Structure-aware mutation of a valid v8 segment with recomputed trailer CRC so
            // libFuzzer mutates past checksum barriers.
            let mut seg = seed_segment();
            if seg.len() > TRAILER_LEN && payload.len() >= 2 {
                let body_len = seg.len() - TRAILER_LEN;
                let mut i = 0;
                while i + 1 < payload.len() && i < 32 {
                    let pos = (payload[i] as usize) % body_len;
                    seg[pos] ^= payload[i + 1];
                    i += 2;
                }
                // Recompute trailer footer CRC32 so footer parser runs on mutated footer bytes.
                let t = seg.len() - TRAILER_LEN;
                let footer_off = u64::from_le_bytes(seg[t..t + 8].try_into().unwrap()) as usize;
                let footer_len = u32::from_le_bytes(seg[t + 8..t + 12].try_into().unwrap()) as usize;
                if footer_off.saturating_add(footer_len) <= t {
                    let crc = crc32fast::hash(&seg[footer_off..footer_off + footer_len]);
                    seg[t + 12..t + 16].copy_from_slice(&crc.to_le_bytes());
                }
                read_all(&seg);
            }
        }
        _ => {
            // Direct prefix-compressed data-block with valid LZ4 framing.
            let compressed = lz4_flex::block::compress_prepend_size(payload);
            let crc = crc32fast::hash(&compressed);
            let _ = SegmentReader::decode_data_block_with_doc_ids(&compressed, crc, true, SEGMENT_VERSION);
        }
    }
});
