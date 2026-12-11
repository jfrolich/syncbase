//! `BlockTransformer` end to end, with a real keyed authenticated cipher
//! (`common/aead.rs`, XChaCha20-Poly1305 with the block context as
//! associated data):
//!
//! - confidentiality: no row id, model name, field name, field value, sync
//!   group or search term of a transformed segment or index file is in its
//!   bytes (and all of them are without a transformer);
//! - a wrong key, a tampered ciphertext with its CRC32 recomputed, and a
//!   block moved to another offset or object are rejected, where the same
//!   cipher without associated data accepts the moved block;
//! - a store written by the engine through a transformer answers every read
//!   like a store written without one, through flushes, index merges,
//!   hydration, eviction, import, compaction and reopen, and opens with no
//!   other transformer;
//! - the context of every read is the context of a write, and names the
//!   object and offset the stored bytes lie at;
//! - a transformer that fails a write fails the object, not the engine.
//!
//! Round trips over generated inputs and mutation of the stored bytes are
//! in `codec_fuzz.rs` and `index_codec_fuzz.rs`.

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

use syncbase_core::index::{
    index_object_key, IndexBytes, IndexFileBuilder, Posting,
};
use syncbase_core::index::check::{check_index, check_index_with};
use syncbase_core::mutation::apply_primitive_op;
use syncbase_core::segment::DataBlockEntry;
use syncbase_core::{
    BlockContext, BlockKind, BlockTransformer, BlockTransformerRef, CommittedEvent, Error, FieldSchema, FieldType, FilterExpr, FooterCache, IndexExecution,
    LoadStrategy, Manifest, MemoryObjectStore, MemoryWalStore, ModelSchema, MutationOp,
    ObjectStore, PartitionedExecution, PartitionedKind, PartitionedOutput, PostingKey,
    QueryLimits, QuerySpec, Result, RowKey, RowState, SchemaDescriptor, SegmentBuilder,
    SegmentFooter, SegmentReader, Step, SyncbaseEngine, Tail, Value, WalStore,
};

#[path = "common/aead.rs"]
mod aead;
use aead::{aead, is_transform_error, AeadBlockTransformer, OVERHEAD};

// ---------------------------------------------------------------------------
// Fixture
// ---------------------------------------------------------------------------

fn schema() -> SchemaDescriptor {
    let field = |name: &str, indexed: bool, full_text: bool| FieldSchema {
        name: name.into(),
        field_type: FieldType::String,
        indexed,
        lazy: false,
        crdt_codec: None,
        full_text,
    };
    let mut s = SchemaDescriptor::new();
    for model in ["Invoice", "Patient"] {
        s.add_model(ModelSchema {
            name: model.into(),
            load_strategy: LoadStrategy::Partial,
            fields: vec![
                field("diagnosis", false, true),
                field("clinic", true, false),
                field("memo", false, false),
            ],
            indexes: vec![],
            allowed_sync_group_prefixes: vec![],
        });
    }
    s
}

const CLINICS: [&str; 3] = ["northwing", "eastwing", "southwing"];
const WORDS: [&str; 5] = ["migraine", "fracture", "asthma", "diabetes", "anemia"];

fn id(n: usize) -> String {
    format!("c0ffee00-{n:04x}-4000-8000-{:012x}", n * 7919)
}

fn put(model: &str, n: usize, rev: usize) -> MutationOp {
    MutationOp::Put {
        model: model.into(),
        id: id(n),
        fields: [
            (
                "diagnosis".to_string(),
                Value::String(format!("{} {} stage{rev}", WORDS[n % 5], WORDS[(n / 5 + rev) % 5])),
            ),
            ("clinic".to_string(), Value::String(CLINICS[(n + rev) % 3].into())),
            ("memo".to_string(), Value::String(format!("confidential-memo-{n}-{rev}"))),
        ]
        .into(),
        sync_groups: vec![format!("ward:{}", n % 4)],
    }
}

fn row(model: &str, n: usize, seq: u64) -> (RowKey, RowState) {
    let mut r = RowState::default();
    apply_primitive_op(&mut r, seq, &put(model, n, 0)).unwrap();
    (RowKey::new(model, id(n)), r)
}

/// What nobody without the key may learn from a stored segment or index
/// file of the fixture: every string here is in the encoded rows, the
/// footer or the postings.
const SECRETS: [&str; 9] = [
    "c0ffee00-",
    "Patient",
    "Invoice",
    "diagnosis",
    "confidential-memo",
    "migraine",
    "northwing",
    "ward:",
    "clinic",
];

fn contains(haystack: &[u8], needle: &str) -> bool {
    haystack.windows(needle.len()).any(|w| w == needle.as_bytes())
}

fn secrets_in(bytes: &[u8]) -> Vec<&'static str> {
    SECRETS.into_iter().filter(|s| contains(bytes, s)).collect()
}

fn store_with(key: &str, bytes: &[u8]) -> MemoryObjectStore {
    let store = MemoryObjectStore::new();
    store.put(key, bytes.to_vec()).unwrap();
    store
}

fn segment_rows() -> BTreeMap<RowKey, RowState> {
    (0..60)
        .map(|n| row(if n % 2 == 0 { "Patient" } else { "Invoice" }, n, n as u64 + 1))
        .collect()
}

fn stored<'a>(bytes: &'a [u8], b: &DataBlockEntry) -> &'a [u8] {
    &bytes[b.offset as usize..b.offset as usize + b.len as usize]
}

// ---------------------------------------------------------------------------
// Segments
// ---------------------------------------------------------------------------

#[test]
fn a_transformed_segment_keeps_its_rows_confidential() {
    let rows = segment_rows();
    let (plain, _) = SegmentBuilder::new(512).build("seg", 0, &rows, &schema());
    // The control: without a transformer every secret is in the bytes
    // (uncompressed blocks would show all of them; LZ4 keeps literals).
    assert_eq!(secrets_in(&plain), SECRETS);

    let t = aead(1);
    let (sealed, meta) =
        SegmentBuilder::new(512).with_block_transformer(t.clone()).build("seg", 0, &rows, &schema());
    assert_eq!(secrets_in(&sealed), Vec::<&str>::new());
    // Nothing of the plain segment but the magic and the trailer's fixed
    // fields survives: no 16 bytes of any stored block are the same.
    let footer = SegmentReader::read_footer_with(&store_with("seg", &sealed), "seg", &t).unwrap();
    let plain_footer = SegmentReader::read_footer(&store_with("seg", &plain), "seg").unwrap();
    assert!(footer.data_blocks.len() > 3);
    for (b, p) in footer.data_blocks.iter().zip(&plain_footer.data_blocks) {
        let (sealed_block, plain_block) = (stored(&sealed, b), stored(&plain, p));
        assert_eq!(sealed_block.len(), plain_block.len() + OVERHEAD);
        let windows: BTreeSet<&[u8]> = plain_block.windows(16).collect();
        assert!(sealed_block.windows(16).all(|w| !windows.contains(w)));
    }
    // The metadata the manifest keeps is that of the rows either way.
    assert_eq!((meta.row_count, &meta.min_key, &meta.max_key), (60, &rows.keys().next().cloned(), &rows.keys().last().cloned()));

    // Two writes of the same rows under the same key differ (a fresh nonce
    // per block), so equal blocks cannot be told from their bytes.
    let (again, _) =
        SegmentBuilder::new(512).with_block_transformer(t.clone()).build("seg", 0, &rows, &schema());
    assert_ne!(stored(&sealed, &footer.data_blocks[0]), stored(&again, &footer.data_blocks[0]));

    // The key holder reads every row.
    let store = store_with("seg", &sealed);
    let got: BTreeMap<RowKey, RowState> =
        SegmentReader::iter_rows(&store, "seg".into(), footer).collect::<Result<_>>().unwrap();
    assert_eq!(got, rows);
}

#[test]
fn a_transformed_segment_opens_with_no_other_key_and_under_no_other_id() {
    let rows = segment_rows();
    let t = aead(1);
    let (sealed, _) =
        SegmentBuilder::new(512).with_block_transformer(t.clone()).build("seg", 0, &rows, &schema());
    let store = store_with("seg", &sealed);
    let footer = SegmentReader::read_footer_with(&store, "seg", &t).unwrap();

    // The footer.
    assert!(is_transform_error(&SegmentReader::read_footer_with(&store, "seg", &aead(2))));
    assert!(SegmentReader::read_footer(&store, "seg").is_err());
    store.put("seg-2", sealed.clone()).unwrap();
    assert!(is_transform_error(&SegmentReader::read_footer_with(&store, "seg-2", &t)));

    // A data block, by a reader that got hold of the decoded footer (the
    // offsets and checksums of the stored blocks) but not of the key.
    let b = &footer.data_blocks[1];
    let wrong_key = SegmentFooter { transformer: aead(2), ..footer.clone() };
    let no_key = SegmentFooter { transformer: BlockTransformerRef::default(), ..footer.clone() };
    assert!(SegmentReader::decode_data_block_of(stored(&sealed, b), "seg", &no_key, b).is_err());
    assert!(is_transform_error(&SegmentReader::decode_data_block_of(stored(&sealed, b), "seg", &wrong_key, b)));
    assert!(is_transform_error(&SegmentReader::decode_data_block_of(stored(&sealed, b), "seg-2", &footer, b)));
    assert_eq!(
        SegmentReader::decode_data_block_of(stored(&sealed, b), "seg", &footer, b).unwrap().len(),
        b.row_count as usize
    );
    // Every read path fails the same way through a footer of the wrong key.
    let key = rows.keys().next().unwrap();
    assert!(is_transform_error(&SegmentReader::get(&store, "seg", &wrong_key, key)));
    assert!(is_transform_error(&SegmentReader::scan_model(&store, "seg", &wrong_key, "Patient")));
    assert!(SegmentReader::iter_rows(&store, "seg".into(), wrong_key).any(|r| is_transform_error(&r)));
}

/// CRC32 guards against storage faults, not against an adversary, who
/// recomputes it. Whoever can rewrite the stored bytes and the checksum a
/// reader is given still cannot change a block.
#[test]
fn tampered_ciphertext_is_rejected_when_its_checksum_is_recomputed() {
    let rows = segment_rows();
    let t = aead(1);
    let (sealed, meta) =
        SegmentBuilder::new(512).with_block_transformer(t.clone()).build("seg", 0, &rows, &schema());
    let footer = SegmentReader::read_footer_with(&store_with("seg", &sealed), "seg", &t).unwrap();
    let b = &footer.data_blocks[2];
    let good = stored(&sealed, b);
    // The nonce, the first and a middle byte of the ciphertext, the tag.
    for at in [0, aead::NONCE_LEN, good.len() / 2, good.len() - 1] {
        let mut bad = good.to_vec();
        bad[at] ^= 0x01;
        let entry = DataBlockEntry { crc32: crc32fast::hash(&bad), ..b.clone() };
        let r = SegmentReader::decode_data_block_of(&bad, "seg", &footer, &entry);
        assert!(is_transform_error(&r), "flip at {at} accepted");
        // With the checksum of the footer the storage layer notices first.
        let r = SegmentReader::decode_data_block_of(&bad, "seg", &footer, b);
        assert!(matches!(r, Err(Error::ChecksumMismatch { .. })));
    }
    // Truncated to less than a nonce and a tag, and extended.
    for bad in [good[..OVERHEAD - 1].to_vec(), [good, &[0u8][..]].concat()] {
        let entry = DataBlockEntry { crc32: crc32fast::hash(&bad), len: bad.len() as u32, ..b.clone() };
        assert!(is_transform_error(&SegmentReader::decode_data_block_of(&bad, "seg", &footer, &entry)));
    }
    // The footer, with the trailer's checksum recomputed.
    let mut loc = meta.footer;
    let mut bad = sealed[loc.offset as usize..loc.offset as usize + loc.len as usize].to_vec();
    bad[30] ^= 0x80;
    loc.crc32 = crc32fast::hash(&bad);
    assert!(is_transform_error(&SegmentReader::decode_footer_with(&bad, loc, "seg", &t)));
}

/// A block is bound to its offset, its segment and its kind by the
/// associated data ([`BlockContext::aad`]). Each move below hands the
/// reader intact stored bytes with a matching checksum.
#[test]
fn a_block_moved_to_another_place_is_rejected_through_the_offset_bound_aad() {
    let rows = segment_rows();
    let t = aead(1);
    let build = |t: &BlockTransformerRef, id: &str| {
        let (bytes, meta) =
            SegmentBuilder::new(512).with_block_transformer(t.clone()).build(id, 0, &rows, &schema());
        let footer = SegmentReader::read_footer_with(&store_with(id, &bytes), id, t).unwrap();
        (bytes, meta, footer)
    };
    let (sealed, meta, footer) = build(&t, "seg");
    let blocks = &footer.data_blocks;
    assert!(blocks.len() > 3);
    // The entry of block `at` describing the stored bytes of block `from`.
    let entry_for = |blocks: &[DataBlockEntry], at: usize, from: usize| DataBlockEntry {
        len: blocks[from].len,
        crc32: blocks[from].crc32,
        compressed: blocks[from].compressed,
        ..blocks[at].clone()
    };

    // Another block of the same segment at this block's offset.
    for (at, from) in [(0, 1), (1, 0), (2, 3), (3, 0)] {
        let r = SegmentReader::decode_data_block_of(
            stored(&sealed, &blocks[from]),
            "seg",
            &footer,
            &entry_for(blocks, at, from),
        );
        assert!(is_transform_error(&r), "block {from} accepted at the offset of block {at}");
    }
    // The block at the same offset of another segment of the same key.
    let (other, _, other_footer) = build(&t, "seg-other");
    let ob = &other_footer.data_blocks[1];
    assert_eq!(ob.offset, blocks[1].offset);
    assert!(is_transform_error(&SegmentReader::decode_data_block_of(stored(&other, ob), "seg", &footer, ob)));
    assert!(SegmentReader::decode_data_block_of(stored(&other, ob), "seg-other", &other_footer, ob).is_ok());
    // A data block where the footer is expected, and the footer as a data
    // block (the kind is part of the associated data, whatever the offset).
    let loc = syncbase_core::FooterLoc { offset: blocks[0].offset, len: blocks[0].len, crc32: blocks[0].crc32 };
    assert!(is_transform_error(&SegmentReader::decode_footer_with(stored(&sealed, &blocks[0]), loc, "seg", &t)));
    let footer_bytes = &sealed[meta.footer.offset as usize..(meta.footer.offset + u64::from(meta.footer.len)) as usize];
    let as_block = DataBlockEntry {
        offset: meta.footer.offset,
        len: meta.footer.len,
        crc32: meta.footer.crc32,
        ..blocks[0].clone()
    };
    assert!(is_transform_error(&SegmentReader::decode_data_block_of(footer_bytes, "seg", &footer, &as_block)));

    // The control: the same cipher and key without associated data
    // authenticates each block but not its place, and the moved block
    // decodes as if it were the block asked for: the rows of block 1 are
    // returned for block 0, and a whole segment reads under any id.
    let unbound: BlockTransformerRef = AeadBlockTransformer::without_context([1; 32]).into();
    let (loose, _, loose_footer) = build(&unbound, "seg");
    let lb = &loose_footer.data_blocks;
    let moved = SegmentReader::decode_data_block_of(stored(&loose, &lb[1]), "seg", &loose_footer, &entry_for(lb, 0, 1))
        .unwrap();
    assert_eq!(moved[0].0, lb[1].min_key);
    assert_ne!(moved[0].0, lb[0].min_key);
    assert!(SegmentReader::read_footer_with(&store_with("anywhere", &loose), "anywhere", &unbound).is_ok());
}

// ---------------------------------------------------------------------------
// Index files
// ---------------------------------------------------------------------------

fn index_file(file_id: &str, t: &BlockTransformerRef) -> Vec<u8> {
    let mut b = IndexFileBuilder::new(file_id).with_block_size(128).with_block_transformer(t.clone());
    let key = |index: &str, value: &str| PostingKey::index("Patient", index, value);
    b.add_list(&key("__doc", ""), (0..80).map(|d| Posting::row(d, id(d as usize)))).unwrap();
    for word in ["anemia", "asthma", "migraine"] {
        b.add_list(&key("__ft:diagnosis", word), (0..80).step_by(3).map(|d| Posting::full_text(d, 1, 3)))
            .unwrap();
    }
    b.add_list(&key("clinic", "northwing"), (0..80).step_by(2).map(Posting::plain)).unwrap();
    b.finish().unwrap().0
}

#[test]
fn a_transformed_index_file_keeps_its_keys_and_postings_confidential() {
    let plain = index_file("idx", &BlockTransformerRef::default());
    for secret in ["c0ffee00-", "Patient", "diagnosis", "migraine", "northwing", "clinic"] {
        assert!(contains(&plain, secret), "{secret} is not in the plain file");
    }
    let t = aead(4);
    let sealed = index_file("idx", &t);
    assert_eq!(secrets_in(&sealed), Vec::<&str>::new());

    let want = IndexBytes::open(&plain).unwrap().read_all().unwrap();
    let object = index_object_key("idx");
    assert_eq!(IndexBytes::open_with(&sealed, object.clone(), &t).unwrap().read_all().unwrap(), want);
    assert!(is_transform_error(&IndexBytes::open_with(&sealed, object.clone(), &aead(5)).map(drop)));
    assert!(is_transform_error(&IndexBytes::open_with(&sealed, index_object_key("idx-2"), &t).map(drop)));
    assert!(IndexBytes::open(&sealed).is_err());
}

// ---------------------------------------------------------------------------
// A transformer that fails
// ---------------------------------------------------------------------------

/// Reads as the identity; fails every write once `fail` is set (a key
/// service that became unreachable).
#[derive(Default)]
struct FailingWrites {
    fail: std::sync::atomic::AtomicBool,
}

impl BlockTransformer for FailingWrites {
    fn transform_write(&self, ctx: &BlockContext<'_>, block: Vec<u8>) -> Result<Vec<u8>> {
        if self.fail.load(std::sync::atomic::Ordering::SeqCst) {
            return Err(Error::BlockTransform(format!("no key for {}", ctx.object)));
        }
        Ok(block)
    }
    fn transform_read<'a>(&self, _: &BlockContext<'_>, stored: &'a [u8]) -> Result<Cow<'a, [u8]>> {
        Ok(Cow::Borrowed(stored))
    }
}

#[test]
fn a_failing_transformer_fails_the_write_and_leaves_the_engine_usable() {
    let failing = Arc::new(FailingWrites::default());
    let t = BlockTransformerRef::new(failing.clone());
    failing.fail.store(true, std::sync::atomic::Ordering::SeqCst);

    // Builders report the transformer's error.
    let rows = segment_rows();
    let r = SegmentBuilder::new(512)
        .with_block_transformer(t.clone())
        .try_build_with_doc_ids("seg", 0, &rows, &BTreeMap::new(), &schema());
    assert!(matches!(&r, Err(Error::BlockTransform(m)) if m == "no key for seg"), "{:?}", r.err());
    let mut b = IndexFileBuilder::new("idx").with_block_transformer(t.clone());
    b.add_list(&PostingKey::index("Patient", "clinic", "northwing"), [Posting::plain(1)]).unwrap();
    assert!(matches!(b.finish(), Err(Error::BlockTransform(m)) if m == "no key for index/idx.sbidx"));

    // The engine: the flush fails, nothing is published, the rows stay
    // readable, and the same flush succeeds once the transformer does.
    let mut e = SyncbaseEngine::open_with_block_transformer(
        schema(),
        MemoryObjectStore::new(),
        MemoryWalStore::new(),
        t,
    )
    .unwrap();
    for n in 0..20 {
        e.commit_authoritative(None, put("Patient", n, 0)).unwrap();
    }
    assert!(is_transform_error(&e.flush_l0()));
    assert!(e.manifest().segments.is_empty() && e.manifest().index.runs.is_empty());
    assert_eq!(e.objects().list_prefix("seg-").unwrap(), Vec::<String>::new());
    assert_eq!(e.objects().list_prefix("index/").unwrap(), Vec::<String>::new());
    assert_eq!(e.scan_model("Patient", None).unwrap().len(), 20);

    failing.fail.store(false, std::sync::atomic::Ordering::SeqCst);
    e.commit_authoritative(None, put("Patient", 20, 0)).unwrap();
    // The memtable the failed flush froze, then the row written since.
    e.flush_l0().unwrap().expect("a segment");
    let flushed: Vec<u64> = e.manifest().segments.iter().map(|s| s.row_count).collect();
    assert_eq!(flushed, [20, 1]);
    assert_eq!(e.scan_model("Patient", None).unwrap().len(), 21);
    check_index(e.objects(), e.manifest(), &schema(), true).unwrap();
}

// ---------------------------------------------------------------------------
// The engine
// ---------------------------------------------------------------------------

/// A WAL the test keeps a handle to, so a store can be opened again.
#[derive(Clone, Default)]
struct SharedWal(Arc<MemoryWalStore>);

impl WalStore for SharedWal {
    fn append(&self, events: &[CommittedEvent]) -> Result<()> {
        self.0.append(events)
    }
    fn read_from(&self, after_seq: u64) -> Result<Vec<CommittedEvent>> {
        self.0.read_from(after_seq)
    }
    fn trim_up_to(&self, seq: u64) -> Result<()> {
        self.0.trim_up_to(seq)
    }
    fn load_manifest(&self) -> Result<Manifest> {
        self.0.load_manifest()
    }
    fn save_manifest(&self, manifest: &Manifest) -> Result<()> {
        self.0.save_manifest(manifest)
    }
}

type Engine = SyncbaseEngine<Arc<MemoryObjectStore>, SharedWal>;

#[derive(Clone, Default)]
struct Disk {
    objects: Arc<MemoryObjectStore>,
    wal: SharedWal,
}

impl Disk {
    fn open(&self, t: &BlockTransformerRef) -> Result<Engine> {
        SyncbaseEngine::open_with_block_transformer(schema(), self.objects.clone(), self.wal.clone(), t.clone())
    }
}

/// The keys of the segments and index files the manifest names.
fn block_objects(e: &Engine) -> Vec<String> {
    let m = e.manifest();
    m.segments
        .iter()
        .map(|s| s.id.clone())
        .chain(m.index.files().map(|f| index_object_key(&f.id)))
        .collect()
}

fn search(e: &Engine, model: &str, filter: FilterExpr) -> Vec<String> {
    let spec = QuerySpec::new(model).with_filter(filter);
    e.view().query(&spec, None).unwrap().hits.into_iter().map(|h| h.id).collect()
}

/// Everything a reader can ask of the engine, by every read path.
#[derive(Debug, PartialEq)]
struct Answers {
    rows: Vec<(RowKey, RowState)>,
    scans: Vec<Vec<(RowKey, RowState)>>,
    points: Vec<Option<RowState>>,
    range: Vec<(RowKey, RowState)>,
    by_clinic: Vec<Vec<(RowKey, RowState)>>,
    by_group: Vec<(RowKey, RowState)>,
    text: Vec<Vec<String>>,
    eq: Vec<String>,
}

fn answers(e: &Engine) -> Answers {
    Answers {
        rows: e.export_confirmed_rows(true).unwrap(),
        scans: ["Invoice", "Patient"].iter().map(|m| e.scan_model(m, None).unwrap()).collect(),
        points: (0..400).step_by(7).map(|n| e.get("Patient", &id(n)).unwrap()).collect(),
        range: e.scan_range("Patient", Some(&id(40)), Some(&id(90)), Some(25), None).unwrap(),
        by_clinic: CLINICS.iter().map(|c| e.scan_index("Patient", "clinic", c, None).unwrap()).collect(),
        by_group: e.scan_sync_group("ward:2", None).unwrap(),
        text: WORDS
            .iter()
            .map(|w| search(e, "Patient", FilterExpr::text(Some("diagnosis".into()), *w)))
            .collect(),
        eq: search(e, "Invoice", FilterExpr::eq("clinic", Value::String("eastwing".into()))),
    }
}

/// One workload for both engines. `check` runs after every phase.
fn workload(e: &mut Engine, mut check: impl FnMut(&Engine, &str)) {
    // Ten flushes: more index runs than the merge policy keeps, so index
    // run merges run in between.
    for batch in 0..10 {
        for n in batch * 30..batch * 30 + 30 {
            e.commit_authoritative(None, put(if n % 3 == 0 { "Invoice" } else { "Patient" }, n, 0)).unwrap();
        }
        // New versions and deletes of flushed rows (delete sets).
        if batch > 0 {
            for n in ((batch - 1) * 30..batch * 30).step_by(4) {
                e.commit_authoritative(None, put(if n % 3 == 0 { "Invoice" } else { "Patient" }, n, batch)).unwrap();
            }
            let n = batch * 30 - 5;
            let model = if n % 3 == 0 { "Invoice" } else { "Patient" };
            e.commit_authoritative(
                None,
                MutationOp::Delete { model: model.into(), id: id(n), sync_groups: None },
            )
            .unwrap();
        }
        e.flush_l0().unwrap().expect("a segment");
        if batch == 0 || batch == 9 {
            check(e, "flush");
        }
    }
    assert!(
        e.manifest().index.runs.iter().any(|r| r.tier > 0),
        "no index run merge ran: {:?}",
        e.manifest().index.runs.iter().map(|r| r.tier).collect::<Vec<_>>()
    );

    // Unflushed rows over flushed ones.
    for n in 300..330 {
        e.commit_authoritative(None, put("Patient", n, 0)).unwrap();
    }
    check(e, "memtable");

    let head = e.head_seq();
    let hydrated: Vec<(RowKey, RowState)> = (330..350).map(|n| row("Patient", n, head)).collect();
    e.hydrate_rows(&hydrated, None).unwrap();
    check(e, "hydrate");
    e.flush_l0().unwrap().expect("a segment");
    check(e, "flush after hydrate");

    // A segment from elsewhere, written without a transformer.
    let imported: BTreeMap<RowKey, RowState> = (350..380).map(|n| row("Patient", n, head)).collect();
    let (bytes, _) = SegmentBuilder::default().build("bootstrap", 0, &imported, &schema());
    e.import_segment(bytes, "seg-import-1", 0).unwrap();
    check(e, "import");

    let evict: Vec<RowKey> = (0..300).step_by(11).filter(|n| n % 3 != 0).map(|n| RowKey::new("Patient", id(n))).collect();
    e.evict_rows(&evict).unwrap();
    check(e, "evict");

    e.compact_all(0, None).unwrap().expect("a compacted segment");
    assert_eq!(e.manifest().segments.len(), 1);
    check(e, "compact");

    for n in 380..400 {
        e.commit_authoritative(None, put("Patient", n, 1)).unwrap();
    }
    e.flush_l0().unwrap().expect("a segment");
    for n in 0..10 {
        e.commit_authoritative(None, put("Invoice", n * 3, 9)).unwrap();
    }
    check(e, "after compaction");
}

#[test]
fn an_engine_behind_a_transformer_answers_like_one_without() {
    let t = aead(21);
    let (plain_disk, sealed_disk) = (Disk::default(), Disk::default());
    let mut plain = plain_disk.open(&BlockTransformerRef::default()).unwrap();
    let mut sealed = sealed_disk.open(&t).unwrap();
    assert!(plain.block_transformer().is_identity() && !sealed.block_transformer().is_identity());

    let mut expected = Vec::new();
    workload(&mut plain, |e, phase| {
        check_index(e.objects(), e.manifest(), &schema(), true).unwrap_or_else(|err| panic!("{phase}: {err}"));
        // The control of the confidentiality check below.
        for key in block_objects(e) {
            assert!(!secrets_in(&e.objects().get(&key).unwrap()).is_empty(), "{phase}: {key}");
        }
        expected.push(answers(e));
    });
    let mut phases = expected.iter();
    workload(&mut sealed, |e, phase| {
        assert_eq!(&answers(e), phases.next().unwrap(), "{phase}");
        check_index_with(e.objects(), e.manifest(), &schema(), true, &t)
            .unwrap_or_else(|err| panic!("{phase}: {err}"));
        let objects = block_objects(e);
        assert!(objects.iter().any(|k| k.starts_with("index/")) && objects.iter().any(|k| k.starts_with("seg-")));
        for key in objects {
            let bytes = e.objects().get(&key).unwrap();
            assert_eq!(secrets_in(&bytes), Vec::<&str>::new(), "{phase}: {key}");
        }
    });
    assert!(phases.next().is_none());
    let last = expected.last().unwrap();
    assert!(last.rows.len() > 300 && last.text.iter().all(|ids| !ids.is_empty()) && !last.eq.is_empty());
    // The imported segment was written again through the transformer: the
    // bytes handed to `import_segment` are not in the store.
    assert!(sealed.objects().get("bootstrap").is_err());
    let m = sealed.manifest().clone();
    drop(sealed);

    // Opened again with the key: the same answers, unflushed rows included.
    let reopened = sealed_disk.open(&t).unwrap();
    assert_eq!(&answers(&reopened), last);
    drop(reopened);
    // With another key, and with none.
    assert!(is_transform_error(&sealed_disk.open(&aead(22)).map(drop)));
    assert!(sealed_disk.open(&BlockTransformerRef::default()).is_err());
    // The checker and the stepped executors need the transformer too.
    assert!(check_index(&*sealed_disk.objects, &m, &schema(), true).is_err());
    assert!(check_index_with(&*sealed_disk.objects, &m, &schema(), true, &aead(22)).is_err());

    // The stepped executors over the flushed store (no tail), as a host
    // that fetches ranges itself runs them.
    let store = &*sealed_disk.objects;
    let spec = QuerySpec::new("Patient").with_filter(FilterExpr::text(Some("diagnosis".into()), "asthma"));
    let flushed = |disk: &Disk, t: &BlockTransformerRef| -> Result<Vec<String>> {
        let mut exec = IndexExecution::query(
            &schema(),
            &disk.wal.load_manifest()?,
            spec.clone(),
            None,
            Tail::empty(),
            &QueryLimits::default(),
            &FooterCache::default(),
        )?
        .with_block_transformer(t.clone());
        Ok(exec.run(&*disk.objects)?.into_query()?.hits.into_iter().map(|h| h.id).collect())
    };
    let want = flushed(&plain_disk, &BlockTransformerRef::default()).unwrap();
    assert!(want.len() > 20);
    assert_eq!(flushed(&sealed_disk, &t).unwrap(), want);
    assert!(is_transform_error(&flushed(&sealed_disk, &aead(22))));
    assert!(flushed(&sealed_disk, &BlockTransformerRef::default()).is_err());

    let partitioned = |t: &BlockTransformerRef| -> Result<Vec<String>> {
        let mut exec =
            PartitionedExecution::new(PartitionedKind::Query, &schema(), spec.clone(), None, &QueryLimits::default())?
                .with_block_transformer(t.clone());
        exec.add_partition("p0", &m, Vec::new(), &FooterCache::default())?;
        let mut supplied = Vec::new();
        loop {
            match exec.step(std::mem::take(&mut supplied))? {
                Step::Need(reqs) => {
                    for r in reqs {
                        // Partition 0 asks for `0:<object key>`.
                        let key = r.key.strip_prefix("0:").expect("a request of partition 0");
                        let bytes = store.get_range(key, r.offset, r.len as usize)?;
                        supplied.push((r, bytes));
                    }
                }
                Step::Done(PartitionedOutput::Query(q)) => return Ok(q.hits.into_iter().map(|h| h.id).collect()),
                Step::Done(other) => panic!("{other:?}"),
            }
        }
    };
    assert_eq!(partitioned(&t).unwrap(), want);
    assert!(is_transform_error(&partitioned(&aead(22))));
}

// ---------------------------------------------------------------------------
// Contexts
// ---------------------------------------------------------------------------

type Place = (BlockKind, String, u64);

/// The AEAD transformer, recording the context and stored bytes of every
/// write and the context of every read.
struct Recording {
    inner: AeadBlockTransformer,
    writes: Mutex<Vec<(Place, Vec<u8>)>>,
    reads: Mutex<BTreeSet<(u8, String, u64)>>,
}

impl BlockTransformer for Recording {
    fn transform_write(&self, ctx: &BlockContext<'_>, block: Vec<u8>) -> Result<Vec<u8>> {
        let stored = self.inner.transform_write(ctx, block)?;
        self.writes
            .lock()
            .unwrap()
            .push(((ctx.kind, ctx.object.to_string(), ctx.offset), stored.clone()));
        Ok(stored)
    }
    fn transform_read<'a>(&self, ctx: &BlockContext<'_>, stored: &'a [u8]) -> Result<Cow<'a, [u8]>> {
        self.reads.lock().unwrap().insert((ctx.kind.tag(), ctx.object.to_string(), ctx.offset));
        self.inner.transform_read(ctx, stored)
    }
}

/// The context a transformer is given is where the block lies: the key the
/// object is stored under and the offset of the stored bytes in it, on
/// write (before the object exists) and on read, for every object the
/// engine writes.
#[test]
fn contexts_name_the_object_key_and_offset_of_every_stored_block() {
    let rec = Arc::new(Recording {
        inner: AeadBlockTransformer::new([8; 32]),
        writes: Mutex::default(),
        reads: Mutex::default(),
    });
    let disk = Disk::default();
    let mut e = disk.open(&BlockTransformerRef::new(rec.clone())).unwrap();
    workload(&mut e, |e, _| drop(answers(e)));
    let live: BTreeSet<String> = block_objects(&e).into_iter().collect();
    drop(e);

    let writes = rec.writes.lock().unwrap();
    let mut places = BTreeSet::new();
    let mut covered: BTreeMap<&str, u64> = BTreeMap::new();
    let mut kinds = BTreeSet::new();
    for ((kind, object, offset), stored) in writes.iter() {
        assert!(places.insert((kind.tag(), object.clone(), *offset)), "{kind:?} {object}+{offset} written twice");
        let segment = matches!(kind, BlockKind::SegmentData | BlockKind::SegmentFooter);
        assert_eq!(object.starts_with("index/"), !segment, "{kind:?} in {object}");
        kinds.insert(kind.tag());
        if live.contains(object) {
            let at = disk.objects.get_range(object, *offset, stored.len()).unwrap();
            assert_eq!(&at, stored, "{kind:?} {object}+{offset}");
            *covered.entry(object).or_default() += stored.len() as u64;
        }
    }
    assert_eq!(kinds.len(), 4);
    // Every byte of a live object but its magic and trailer went through
    // the transformer.
    assert_eq!(covered.len(), live.len());
    for (object, bytes) in covered {
        let len = disk.objects.len(object).unwrap();
        let unsealed = if object.starts_with("index/") { 8 + 32 } else { 8 + syncbase_core::segment::TRAILER_LEN as u64 };
        assert_eq!(bytes + unsealed, len, "{object}");
    }
    // Reads ask for blocks where they were written, of all four kinds.
    let reads = rec.reads.lock().unwrap();
    assert!(reads.is_subset(&places));
    assert_eq!(reads.iter().map(|r| r.0).collect::<BTreeSet<_>>().len(), 4);
}
