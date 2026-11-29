// -*- mode: Bluespec; -*-
//
// Formal Quint specification for Syncbase's two trickiest distributed protocols:
//   1. `SequencerCompactor`: L0 R2 flush + DO SQLite WAL trim + out-of-band
//      Compactor CAS (`expectedGeneration`) + DO crash/restart + client
//      `readDelta` / `rebootstrapRequired` + `EdgeSegmentReader.readBootstrap`.
//   2. `PartitionedRowMoves`: `PartitionedWorkspaceSequencer` cross-shard row
//      migration (`moveRowPartition`: copy-to-dst then tombstone-on-src) +
//      per-partition vector-clock (`partitionSeqs`) client catch-up & reconnect.
//
// Run:
//   bunx @informalsystems/quint typecheck specs/syncbase.qnt
//   bunx @informalsystems/quint test specs/syncbase.qnt
//   bunx @informalsystems/quint run specs/syncbase.qnt --main=SequencerCompactor --invariant=allInvariants --max-samples=2000 --max-steps=25
//   bunx @informalsystems/quint run specs/syncbase.qnt --main=PartitionedRowMoves --invariant=allInvariants --max-samples=2000 --max-steps=25

// ============================================================================
// Module 1: L0 Flush + WAL Trim + Compactor CAS + readDelta / Bootstrap
// ============================================================================
module SequencerCompactor {
  type RowId = str
  type GroupId = str
  type SegId = int

  // Authoritative per-row state matching Decision 1A:
  //   isDeleted(r) <=> r.deletedAt >= r.recreatedSeq and r.deletedAt > 0
  // Only Put advances recreatedSeq; Patch never revives a deleted row.
  type RowRec = {
    value: int,
    updatedSeq: int,
    recreatedSeq: int,
    deletedAt: int,       // 0 means never deleted
    groups: Set[GroupId],
    groupsSeq: int,
  }

  type WalEntry = {
    seq: int,
    rowId: RowId,
    row: RowRec,
  }

  type Segment = {
    id: SegId,
    level: int,           // 0 = L0, 1 = L1
    minSeq: int,
    maxSeq: int,
    rows: RowId -> RowRec,
  }

  type Manifest = {
    generation: int,
    headSeq: int,
    flushedSeq: int,
    segIds: Set[SegId],
  }

  // Pending in-flight compactor job snapshotted at `baseGen`
  type CompactorJob = {
    active: bool,
    baseGen: int,
    inputSegIds: Set[SegId],
    mergedRows: RowId -> RowRec,
    minSeq: int,
    maxSeq: int,
  }

  pure val ROWS: Set[RowId] = Set("r1", "r2")
  pure val GROUPS: Set[GroupId] = Set("eng", "design")
  pure val MAX_SEQ: int = 12

  pure def maxInt(a: int, b: int): int = if (a >= b) a else b
  pure def minInt(a: int, b: int): int = if (a <= b) a else b

  pure def isDeleted(r: RowRec): bool =
    r.deletedAt > 0 and r.deletedAt >= r.recreatedSeq

  // Associative, commutative, idempotent join matching RowState::merge_from (Decision 1A).
  pure def mergeRow(a: RowRec, b: RowRec): RowRec = {
    val useBVal = b.updatedSeq > a.updatedSeq or (b.updatedSeq == a.updatedSeq and b.value >= a.value)
    val useBGroups = b.groupsSeq >= a.groupsSeq
    {
      value: if (useBVal) b.value else a.value,
      updatedSeq: maxInt(a.updatedSeq, b.updatedSeq),
      recreatedSeq: maxInt(a.recreatedSeq, b.recreatedSeq),
      deletedAt: maxInt(a.deletedAt, b.deletedAt),
      groups: if (useBGroups) b.groups else a.groups,
      groupsSeq: maxInt(a.groupsSeq, b.groupsSeq),
    }
  }

  pure def mergeRowMaps(m1: RowId -> RowRec, m2: RowId -> RowRec): RowId -> RowRec = {
    val allKeys = m1.keys().union(m2.keys())
    allKeys.mapBy(k =>
      if (k.in(m1.keys()) and k.in(m2.keys())) mergeRow(m1.get(k), m2.get(k))
      else if (k.in(m1.keys())) m1.get(k)
      else m2.get(k)
    )
  }

  // Sequencer durable state (DO SQLite) + R2 object store + in-flight Compactor
  var sqlManifest: Manifest
  var sqlWal: List[WalEntry]
  var r2Segments: SegId -> Segment
  var r2Manifest: Manifest
  var nextSegId: SegId
  var compactor: CompactorJob

  // Ghost oracle: exact authoritative truth of every committed write (no flushes, no crashes)
  var oracleRows: RowId -> RowRec
  var oracleHeadSeq: int

  // Helper: fold a set of R2 segments into one merged row map
  def foldSegments(ids: Set[SegId]): RowId -> RowRec =
    ids.fold(Map(), (acc, sid) =>
      if (sid.in(r2Segments.keys())) mergeRowMaps(acc, r2Segments.get(sid).rows)
      else acc
    )

  // Helper: reconstruct hot rows from DO SQLite WAL (includes tombstones & syncGroup shadows!)
  val hotRowsFromWal: RowId -> RowRec =
    sqlWal.foldl(Map(), (acc, ev) =>
      mergeRowMaps(acc, Map(ev.rowId -> ev.row))
    )

  // Effective reconstructed Sequencer state after restart from SQLite + R2
  val reconstructedState: RowId -> RowRec =
    mergeRowMaps(foldSegments(sqlManifest.segIds), hotRowsFromWal)

  // What EdgeSegmentReader.readBootstrap(groups) returns:
  // Merge ALL R2 manifest segments + hot rows FIRST, THEN filter live & authorized!
  def bootstrapView(allowed: Set[GroupId]): RowId -> RowRec = {
    val combined = mergeRowMaps(foldSegments(r2Manifest.segIds), hotRowsFromWal)
    val visibleKeys = combined.keys().filter(k =>
      val r = combined.get(k)
      not(isDeleted(r)) and (r.groups == Set() or r.groups.intersect(allowed) != Set())
    )
    visibleKeys.mapBy(k => combined.get(k))
  }

  // What Sequencer.readDelta(afterSeq) returns:
  // rebootstrapRequired iff afterSeq < flushedSeq (including afterSeq == 0 when flushedSeq > 0!)
  def deltaRequiresRebootstrap(afterSeq: int): bool =
    afterSeq < sqlManifest.flushedSeq

  action init = all {
    sqlManifest' = { generation: 0, headSeq: 0, flushedSeq: 0, segIds: Set() },
    sqlWal' = List(),
    r2Segments' = Map(),
    r2Manifest' = { generation: 0, headSeq: 0, flushedSeq: 0, segIds: Set() },
    nextSegId' = 1,
    compactor' = { active: false, baseGen: 0, inputSegIds: Set(), mergedRows: Map(), minSeq: 0, maxSeq: 0 },
    oracleRows' = Map(),
    oracleHeadSeq' = 0,
  }

  // Commit a Put (creates or resurrects a row)
  action commitPut(rid: RowId, v: int, g: Set[GroupId]): bool = all {
    sqlManifest.headSeq < MAX_SEQ,
    g != Set(),
    val seq = sqlManifest.headSeq + 1
    val prev = reconstructedState
    val nextRow: RowRec =
      if (rid.in(prev.keys())) {
        val old = prev.get(rid)
        {
          value: v,
          updatedSeq: seq,
          recreatedSeq: seq,
          deletedAt: old.deletedAt,
          groups: g,
          groupsSeq: seq,
        }
      } else {
        { value: v, updatedSeq: seq, recreatedSeq: seq, deletedAt: 0, groups: g, groupsSeq: seq }
      }
    all {
      sqlManifest' = { ...sqlManifest, headSeq: seq },
      sqlWal' = sqlWal.append({ seq: seq, rowId: rid, row: nextRow }),
      oracleRows' = oracleRows.put(rid, nextRow),
      oracleHeadSeq' = seq,
      r2Segments' = r2Segments,
      r2Manifest' = r2Manifest,
      nextSegId' = nextSegId,
      compactor' = compactor,
    }
  }

  // Commit a Patch on a LIVE row only (Decision 1A: dead-row patches are rejected at Sequencer)
  action commitPatch(rid: RowId, v: int, g: Set[GroupId]): bool = {
    val cur = reconstructedState
    all {
      sqlManifest.headSeq < MAX_SEQ,
      g != Set(),
      rid.in(cur.keys()),
      {
        val old = cur.get(rid)
        val seq = sqlManifest.headSeq + 1
        val nextRow: RowRec = {
          value: v,
          updatedSeq: seq,
          recreatedSeq: old.recreatedSeq,
          deletedAt: old.deletedAt,
          groups: g,
          groupsSeq: seq,
        }
        all {
          not(isDeleted(old)),
          sqlManifest' = { ...sqlManifest, headSeq: seq },
          sqlWal' = sqlWal.append({ seq: seq, rowId: rid, row: nextRow }),
          oracleRows' = oracleRows.put(rid, nextRow),
          oracleHeadSeq' = seq,
          r2Segments' = r2Segments,
          r2Manifest' = r2Manifest,
          nextSegId' = nextSegId,
          compactor' = compactor,
        }
      }
    }
  }

  // Commit a Delete (tombstone)
  action commitDelete(rid: RowId): bool = {
    val cur = reconstructedState
    all {
      sqlManifest.headSeq < MAX_SEQ,
      rid.in(cur.keys()),
      {
        val old = cur.get(rid)
        val seq = sqlManifest.headSeq + 1
        val nextRow: RowRec = {
          ...old,
          updatedSeq: seq,
          deletedAt: seq,
        }
        all {
          not(isDeleted(old)),
          sqlManifest' = { ...sqlManifest, headSeq: seq },
          sqlWal' = sqlWal.append({ seq: seq, rowId: rid, row: nextRow }),
          oracleRows' = oracleRows.put(rid, nextRow),
          oracleHeadSeq' = seq,
          r2Segments' = r2Segments,
          r2Manifest' = r2Manifest,
          nextSegId' = nextSegId,
          compactor' = compactor,
        }
      }
    }
  }

  // Flush hot WAL to R2 L0 segment (includes tombstones! New Bug A fix).
  // Models the real two-step crash boundary:
  //   Step A: write L0 blob to R2 + atomically update SQLite manifest & trim WAL
  //   Step B (may be delayed or interrupted by crash): publish manifest.json to R2
  action flushL0ToR2(publishR2Now: bool): bool = all {
    sqlWal.length() > 0,
    val sid = nextSegId
    val minS = sqlWal[0].seq
    val maxS = sqlWal[sqlWal.length() - 1].seq
    val seg: Segment = {
      id: sid,
      level: 0,
      minSeq: minS,
      maxSeq: maxS,
      rows: hotRowsFromWal,
    }
    val nextManifest: Manifest = {
      generation: sqlManifest.generation + 1,
      headSeq: sqlManifest.headSeq,
      flushedSeq: maxS,
      segIds: sqlManifest.segIds.union(Set(sid)),
    }
    all {
      r2Segments' = r2Segments.put(sid, seg),
      sqlManifest' = nextManifest,
      sqlWal' = List(),
      r2Manifest' = if (publishR2Now) nextManifest else r2Manifest,
      nextSegId' = sid + 1,
      oracleRows' = oracleRows,
      oracleHeadSeq' = oracleHeadSeq,
      compactor' = compactor,
    }
  }

  // Crash/restart after SQLite commit before R2 manifest publish -> publish R2 manifest on recovery
  action publishManifestToR2: bool = all {
    r2Manifest.generation < sqlManifest.generation,
    all {
      r2Manifest' = sqlManifest,
      sqlManifest' = sqlManifest,
      sqlWal' = sqlWal,
      r2Segments' = r2Segments,
      nextSegId' = nextSegId,
      compactor' = compactor,
      oracleRows' = oracleRows,
      oracleHeadSeq' = oracleHeadSeq,
    }
  }

  // Out-of-band Compactor Phase 1: snapshot current R2 manifest (>= 2 segments) and merge rows
  action compactorStart: bool = all {
    not(compactor.active),
    r2Manifest.segIds.size() >= 2,
    val inputs = r2Manifest.segIds
    val merged = foldSegments(inputs)
    val minS = inputs.fold(MAX_SEQ + 1, (m, sid) => minInt(m, r2Segments.get(sid).minSeq))
    val maxS = inputs.fold(0, (m, sid) => maxInt(m, r2Segments.get(sid).maxSeq))
    all {
      compactor' = {
        active: true,
        baseGen: r2Manifest.generation,
        inputSegIds: inputs,
        mergedRows: merged,
        minSeq: minS,
        maxSeq: maxS,
      },
      sqlManifest' = sqlManifest,
      sqlWal' = sqlWal,
      r2Segments' = r2Segments,
      r2Manifest' = r2Manifest,
      nextSegId' = nextSegId,
      oracleRows' = oracleRows,
      oracleHeadSeq' = oracleHeadSeq,
    }
  }

  // Out-of-band Compactor Phase 2: write L1 segment to R2 & CAS on `expectedGeneration`.
  // If Sequencer flushed concurrently (`sqlManifest.generation != compactor.baseGen`),
  // CAS rejects cleanly and discards the stale compaction job without losing the new L0!
  action compactorCommitCas: bool = all {
    compactor.active,
    if (sqlManifest.generation == compactor.baseGen) {
      val sid = nextSegId
      val l1Seg: Segment = {
        id: sid,
        level: 1,
        minSeq: compactor.minSeq,
        maxSeq: compactor.maxSeq,
        rows: compactor.mergedRows,
      }
      val nextManifest: Manifest = {
        generation: sqlManifest.generation + 1,
        headSeq: sqlManifest.headSeq,
        flushedSeq: sqlManifest.flushedSeq,
        segIds: sqlManifest.segIds.exclude(compactor.inputSegIds).union(Set(sid)),
      }
      all {
        r2Segments' = r2Segments.put(sid, l1Seg),
        sqlManifest' = nextManifest,
        r2Manifest' = nextManifest,
        nextSegId' = sid + 1,
        compactor' = { ...compactor, active: false },
        sqlWal' = sqlWal,
        oracleRows' = oracleRows,
        oracleHeadSeq' = oracleHeadSeq,
      }
    } else {
      // Stale generation -> CAS rejected cleanly!
      all {
        compactor' = { ...compactor, active: false },
        sqlManifest' = sqlManifest,
        sqlWal' = sqlWal,
        r2Segments' = r2Segments,
        r2Manifest' = r2Manifest,
        nextSegId' = nextSegId,
        oracleRows' = oracleRows,
        oracleHeadSeq' = oracleHeadSeq,
      }
    }
  }

  action step = any {
    nondet rid = ROWS.oneOf()
    nondet v = Set(1, 2, 3).oneOf()
    nondet g = Set(Set("eng"), Set("design"), Set("eng", "design")).oneOf()
    any {
      commitPut(rid, v, g),
      commitPatch(rid, v, g),
      commitDelete(rid),
    },
    nondet pubNow = Set(true, false).oneOf()
    flushL0ToR2(pubNow),
    publishManifestToR2,
    compactorStart,
    compactorCommitCas,
  }

  // --- FORMAL SAFETY INVARIANTS ---

  // 1. Sequencer reconstructed state ALWAYS equals exact ghost oracle across all flushes,
  //    compactions, CAS aborts, and crash boundaries.
  val invOracleMatchesReconstructed: bool =
    sqlManifest.headSeq == oracleHeadSeq and
    reconstructedState == oracleRows

  // 2. Monotonic manifest bounds: flushedSeq <= headSeq, and every segment referenced in
  //    sqlManifest and r2Manifest actually exists in R2.
  val invManifestIntegrity: bool =
    sqlManifest.flushedSeq <= sqlManifest.headSeq and
    r2Manifest.generation <= sqlManifest.generation and
    sqlManifest.segIds.subseteq(r2Segments.keys()) and
    r2Manifest.segIds.subseteq(r2Segments.keys())

  // 3. Delta coverage: for every possible client cursor `afterSeq in 0..headSeq`,
  //    either `readDelta(afterSeq)` demands rebootstrap OR every seq in `(afterSeq, headSeq]`
  //    is present in `sqlWal` (no silent gaps!).
  val invDeltaCoverage: bool = {
    val walSeqs = sqlWal.foldl(Set(), (s, e) => s.union(Set(e.seq)))
    0.to(sqlManifest.headSeq).forall(afterSeq =>
      deltaRequiresRebootstrap(afterSeq) or
      (afterSeq + 1).to(sqlManifest.headSeq).forall(s => s.in(walSeqs))
    )
  }

  // 4. When R2 manifest is published (steady state), EdgeSegmentReader.readBootstrap(g)
  //    matches the live, authorized oracle rows for EVERY sync group subset — zero zombie
  //    resurrections and zero stale sync-group leaks!
  val invBootstrapExactWhenPublished: bool =
    r2Manifest.generation != sqlManifest.generation or
    Set(Set("eng"), Set("design"), Set("eng", "design")).forall(allowed => {
      val expectedKeys = oracleRows.keys().filter(k =>
        val r = oracleRows.get(k)
        not(isDeleted(r)) and (r.groups == Set() or r.groups.intersect(allowed) != Set())
      )
      val expected = expectedKeys.mapBy(k => oracleRows.get(k))
      bootstrapView(allowed) == expected
    })

  val allInvariants: bool =
    invOracleMatchesReconstructed and
    invManifestIntegrity and
    invDeltaCoverage and
    invBootstrapExactWhenPublished

  // Executable witness test: flush -> delete -> flush -> Put revive -> concurrent flush + CAS abort -> compact
  run casAndTombstoneLifecycleTest =
    init
      .then(commitPut("r1", 1, Set("eng", "design")))
      .then(flushL0ToR2(true))
      .then(commitDelete("r1"))
      .then(flushL0ToR2(true))
      .then(compactorStart)
      .then(commitPut("r1", 2, Set("eng")))
      .then(flushL0ToR2(true))
      // Compactor CAS must abort cleanly because a concurrent flush bumped generation!
      .then(compactorCommitCas)
      .expect(allInvariants and bootstrapView(Set("design")) == Map() and bootstrapView(Set("eng")).keys() == Set("r1"))
      .then(compactorStart)
      .then(compactorCommitCas)
      .expect(allInvariants and sqlManifest.segIds.size() == 1)
}

// ============================================================================
// Module 2: PartitionedWorkspaceSequencer Cross-Shard Row Moves + Vector Clocks
// ============================================================================
module PartitionedRowMoves {
  type ShardId = str
  type RowId = str

  type ShardRow = {
    value: int,
    version: int,       // Monotonic logical version carried across partition moves
    deleted: bool,
  }

  type ShardEvent = {
    seq: int,
    rowId: RowId,
    row: ShardRow,
  }

  type MoveState = {
    active: bool,
    rowId: RowId,
    src: ShardId,
    dst: ShardId,
    copiedRow: ShardRow,
  }

  pure val SHARDS: Set[ShardId] = Set("p1", "p2")
  pure val ROWS: Set[RowId] = Set("r1", "r2")
  pure val MAX_VER: int = 10

  // Per-shard WAL and head seq
  var shardHead: ShardId -> int
  var shardWal: ShardId -> List[ShardEvent]
  var shardRows: ShardId -> (RowId -> ShardRow)

  // Current authoritative shard ownership & logical version counter
  var owner: RowId -> ShardId
  var globalVer: int
  var moveTx: MoveState

  // Client vector clock + local view (receives shard deltas in ANY order!)
  var clientClock: ShardId -> int
  var clientView: RowId -> ShardRow

  // Merge by logical version (higher version wins; tie breaks live over deleted for same version)
  pure def mergeShardRow(a: ShardRow, b: ShardRow): ShardRow =
    if (b.version > a.version) b
    else if (a.version > b.version) a
    else if (not(b.deleted)) b
    else a

  def authoritativeLiveRow(rid: RowId): ShardRow =
    shardRows.get(owner.get(rid)).get(rid)

  action init = all {
    shardHead' = SHARDS.mapBy(_ => 0),
    shardWal' = SHARDS.mapBy(_ => List()),
    shardRows' = SHARDS.mapBy(_ => Map()),
    owner' = Map(),
    globalVer' = 0,
    moveTx' = { active: false, rowId: "r1", src: "p1", dst: "p2", copiedRow: { value: 0, version: 0, deleted: false } },
    clientClock' = SHARDS.mapBy(_ => 0),
    clientView' = Map(),
  }

  // Write (create or update) a row on its owning shard (or assign initial shard if new)
  action writeRow(rid: RowId, targetShard: ShardId, v: int): bool = all {
    not(moveTx.active),
    globalVer < MAX_VER,
    val sid = if (rid.in(owner.keys())) owner.get(rid) else targetShard
    val ver = globalVer + 1
    val seq = shardHead.get(sid) + 1
    val rec: ShardRow = { value: v, version: ver, deleted: false }
    all {
      globalVer' = ver,
      owner' = owner.put(rid, sid),
      shardHead' = shardHead.set(sid, seq),
      shardWal' = shardWal.set(sid, shardWal.get(sid).append({ seq: seq, rowId: rid, row: rec })),
      shardRows' = shardRows.set(sid, shardRows.get(sid).put(rid, rec)),
      moveTx' = moveTx,
      clientClock' = clientClock,
      clientView' = clientView,
    }
  }

  // Move Phase 1 (copy-then-tombstone): write live copy to `dst` with version + 1 FIRST.
  // If the coordinator crashes here, the row is live on BOTH shards (dst has higher version),
  // NEVER lost!
  action movePhase1CopyToDst(rid: RowId, dst: ShardId): bool = all {
    not(moveTx.active),
    globalVer < MAX_VER,
    rid.in(owner.keys()),
    {
      val src = owner.get(rid)
      val srcRec = shardRows.get(src).get(rid)
      val ver = globalVer + 1
      val dstSeq = shardHead.get(dst) + 1
      val copied: ShardRow = { value: srcRec.value, version: ver, deleted: false }
      all {
        src != dst,
        not(srcRec.deleted),
        globalVer' = ver,
        shardHead' = shardHead.set(dst, dstSeq),
        shardWal' = shardWal.set(dst, shardWal.get(dst).append({ seq: dstSeq, rowId: rid, row: copied })),
        shardRows' = shardRows.set(dst, shardRows.get(dst).put(rid, copied)),
        moveTx' = { active: true, rowId: rid, src: src, dst: dst, copiedRow: copied },
        owner' = owner,
        clientClock' = clientClock,
        clientView' = clientView,
      }
    }
  }

  // Move Phase 2: tombstone on `src` at the SAME logical version as the dst copy (so
  // `mergeShardRow` breaks ties in favor of the live dst copy regardless of shard delivery order!)
  // and switch authoritative `owner` to `dst`.
  action movePhase2TombstoneSrc: bool = all {
    moveTx.active,
    val rid = moveTx.rowId
    val src = moveTx.src
    val dst = moveTx.dst
    val srcSeq = shardHead.get(src) + 1
    val tomb: ShardRow = { value: moveTx.copiedRow.value, version: moveTx.copiedRow.version, deleted: true }
    all {
      shardHead' = shardHead.set(src, srcSeq),
      shardWal' = shardWal.set(src, shardWal.get(src).append({ seq: srcSeq, rowId: rid, row: tomb })),
      shardRows' = shardRows.set(src, shardRows.get(src).put(rid, tomb)),
      owner' = owner.put(rid, dst),
      moveTx' = { ...moveTx, active: false },
      globalVer' = globalVer,
      clientClock' = clientClock,
      clientView' = clientView,
    }
  }

  // Client pulls next event from ANY shard `sid` (arbitrary out-of-order shard interleaving!)
  action clientCatchupShard(sid: ShardId): bool = all {
    clientClock.get(sid) < shardHead.get(sid),
    val nextIdx = clientClock.get(sid) // 0-indexed into shardWal[sid]
    val ev = shardWal.get(sid)[nextIdx]
    val nextView =
      if (ev.rowId.in(clientView.keys()))
        clientView.put(ev.rowId, mergeShardRow(clientView.get(ev.rowId), ev.row))
      else
        clientView.put(ev.rowId, ev.row)
    all {
      clientClock' = clientClock.set(sid, nextIdx + 1),
      clientView' = nextView,
      shardHead' = shardHead,
      shardWal' = shardWal,
      shardRows' = shardRows,
      owner' = owner,
      globalVer' = globalVer,
      moveTx' = moveTx,
    }
  }

  action step = any {
    nondet rid = ROWS.oneOf()
    nondet sid = SHARDS.oneOf()
    nondet v = Set(1, 2, 3).oneOf()
    any {
      writeRow(rid, sid, v),
      movePhase1CopyToDst(rid, sid),
    },
    movePhase2TombstoneSrc,
    nondet sid = SHARDS.oneOf()
    clientCatchupShard(sid),
  }

  // --- FORMAL SAFETY INVARIANTS ---

  // 1. Crash safety during move: EVERY created row is live on AT LEAST ONE shard at every
  //    step (never lost even if coordinator crashes between Phase 1 and Phase 2).
  val invNoLostRowDuringMove: bool =
    owner.keys().forall(rid =>
      SHARDS.exists(sid =>
        rid.in(shardRows.get(sid).keys()) and not(shardRows.get(sid).get(rid).deleted)
      )
    )

  // 2. Single live owner after move completes: when no move is in flight, every row is live
  //    on its owning shard and NOT live on any other shard.
  val invSingleLiveOwnerAtRest: bool =
    moveTx.active or
    owner.keys().forall(rid =>
      val own = owner.get(rid)
      rid.in(shardRows.get(own).keys()) and
      not(shardRows.get(own).get(rid).deleted) and
      SHARDS.exclude(Set(own)).forall(other =>
        not(rid.in(shardRows.get(other).keys())) or shardRows.get(other).get(rid).deleted
      )
    )

  // 3. Vector-clock convergence: whenever clientClock equals shardHead on all shards (at rest),
  //    clientView equals the exact authoritative live rows — regardless of which shard's
  //    move events arrived first!
  val invVectorClockConvergence: bool =
    moveTx.active or
    SHARDS.exists(sid => clientClock.get(sid) < shardHead.get(sid)) or
    owner.keys().forall(rid =>
      rid.in(clientView.keys()) and
      not(clientView.get(rid).deleted) and
      clientView.get(rid).value == authoritativeLiveRow(rid).value
    )

  val allInvariants: bool =
    invNoLostRowDuringMove and
    invSingleLiveOwnerAtRest and
    invVectorClockConvergence

  // Witness test: write r1 on p1, move p1->p2, client receives src tombstone BEFORE dst copy
  // AND still converges to the live row on p2!
  run outOfOrderMoveDeliveryTest =
    init
      .then(writeRow("r1", "p1", 42))
      .then(movePhase1CopyToDst("r1", "p2"))
      .expect(invNoLostRowDuringMove)
      .then(movePhase2TombstoneSrc)
      // Client catches up p1 FIRST (sees initial write + move tombstone) BEFORE p2 (live copy)
      .then(clientCatchupShard("p1"))
      .then(clientCatchupShard("p1"))
      .then(clientCatchupShard("p2"))
      .expect(allInvariants and clientView.get("r1").value == 42 and not(clientView.get("r1").deleted))
}
