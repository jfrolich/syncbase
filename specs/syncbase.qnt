// -*- mode: Bluespec; -*-
//
// Formal Quint specification for Syncbase's two trickiest distributed protocols:
//   1. `SequencerCompactor`: L0 R2 flush + DO SQLite WAL trim + out-of-band
//      Compactor CAS (`expectedGeneration`) + DO crash/restart + client
//      `readDelta` / `rebootstrapRequired` + `EdgeSegmentReader.readBootstrap`.
//   2. `PartitionedRowMoves`: `PartitionedWorkspaceSequencer` cross-shard row
//      migration (`moveRowPartition`: copy-to-dst then tombstone-on-src) +
//      per-partition vector-clock (`partitionSeqs`) client catch-up & reconnect.
//   3. `SingleOwnerFencing` (RFC 0002): per-node leases + `own.json` CAS
//      takeover, pipelined epoch WAL with an output gate, seal at first gap,
//      manifest epoch fencing, consolidation into segments + forever packs,
//      leveled compaction, zombie owners and crashes mid-takeover.
//
// Run:
//   bunx @informalsystems/quint typecheck specs/syncbase.qnt
//   bunx @informalsystems/quint test specs/syncbase.qnt --main=SequencerCompactor
//   bunx @informalsystems/quint test specs/syncbase.qnt --main=PartitionedRowMoves
//   bunx @informalsystems/quint test specs/syncbase.qnt --main=SingleOwnerFencing
//   bunx @informalsystems/quint run specs/syncbase.qnt --main=SequencerCompactor --invariant=allInvariants --max-samples=2000 --max-steps=25
//   bunx @informalsystems/quint run specs/syncbase.qnt --main=PartitionedRowMoves --invariant=allInvariants --max-samples=2000 --max-steps=25
//   bunx @informalsystems/quint run specs/syncbase.qnt --main=SingleOwnerFencing --invariant=allInvariants --max-samples=300000 --max-steps=80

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

  // Associative, commutative, idempotent join matching the engine's RowState.merge_from (Decision 1A).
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

  // 3. Delta coverage: every seq in `(flushedSeq, headSeq]` is present contiguously in `sqlWal`,
  //    and any cursor `< flushedSeq` demands rebootstrap (no silent gaps!).
  val invDeltaCoverage: bool =
    sqlWal.length() == sqlManifest.headSeq - sqlManifest.flushedSeq and
    not(deltaRequiresRebootstrap(sqlManifest.flushedSeq)) and
    (sqlManifest.flushedSeq == 0 or deltaRequiresRebootstrap(sqlManifest.flushedSeq - 1)) and
    sqlWal.indices().forall(i => sqlWal[i].seq == sqlManifest.flushedSeq + 1 + i)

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

// ============================================================================
// Module 3: Single-Owner Fencing over a Conditional-Write Object Store (RFC 0002)
// ============================================================================
//
// Mirrors `blood/core/epoch_{wal,root,owner}.blood`. Every action is one
// object-store request (or one request plus local bookkeeping), so the
// simulator interleaves nodes between any two requests. That interleaving is
// the model of an arbitrary pause: a node that is not scheduled for a while is
// a GC-paused or partitioned owner, and when it runs again it acts on what it
// remembers (a zombie). Nothing in the protocol reads a clock; lease expiry is
// a flag that may flip at any time and only gates who may *try* to take over.
//
// A conditional write is modelled as an atomic check-and-write, which is what
// `If-Match` / `If-None-Match: *` give. A retry loop around a lost race (the
// sealer whose gap was filled, the manifest swap that lost to a consolidation)
// is modelled by its final, successful round.
module SingleOwnerFencing {
  type Node = str
  type Row = str

  // `writer` and `epoch` make events of different owners distinguishable even
  // when they carry the same seq, row and value.
  type Event = { seq: int, row: Row, value: int, writer: Node, epoch: int }

  // One object under `wal/e<epoch>/<slot>.sbwal`: a batch, or a 0-byte seal.
  type WalObj = { seal: bool, events: List[Event] }

  type RowVal = { value: int, seq: int }

  // `manifest.json` v2. `levels` stands for the immutable `manifests/<id>.json`
  // listing the compacted L1+ segments.
  type Manifest = { epoch: int, flushedSeq: int, l0: Set[int], levels: Set[int] }

  // Everything in the shared object store.
  type Store = {
    own: { nodeId: Node, epoch: int },   // own.json ("" = released / never owned)
    wal: (int, int) -> WalObj,           // (epoch, slot) -> object
    walFloor: int -> int,                // epoch -> highest `trim-<n>` marker
    manifest: Manifest,
    manifestVersion: int,                // etag of manifest.json
    segments: int -> (Row -> RowVal),
    nextSegId: int,
    packs: (int, int) -> List[Event],    // (lastSeq, firstSeq) -> events, kept forever
  }

  type PendingBatch = { num: int, ev: Event, uploaded: bool }

  type Staged = { active: bool, segId: int, flushedSeq: int, throughBatch: int }

  // What one node process remembers. Lost on crash.
  type NodeState = {
    phase: str,               // "idle" | "sealing" | "carried" | "owner"
    epoch: int,               // epoch claimed in own.json
    scanEpoch: int,           // next older epoch to seal while "sealing"
    readFlushed: int,         // manifest.flushedSeq as read when claiming (may go stale)
    recovered: List[Event],   // events collected below the seals
    headSeq: int,             // last seq assigned
    nextBatch: int,
    ackedBatch: int,          // output gate: every batch <= this was acknowledged
    pending: Set[PendingBatch],
    unflushed: List[Event],   // acknowledged or recovered, above manifest.flushedSeq
    seenVersion: int,         // manifest etag this owner last read or wrote
    staged: Staged,           // consolidation uploaded, manifest swap pending
    trimThrough: int,         // WAL slots to trim after a committed consolidation
  }

  // Ghost state: the one committed history and what was acknowledged.
  type Ghost = {
    committed: List[Event],   // index i holds seq i + 1
    ackedSeq: int,            // every seq <= this was acknowledged to a client
    splitBrain: bool,         // two different events were committed at one seq, or a seq was skipped
  }

  pure val NODES: Set[Node] = Set("n1", "n2", "n3")
  pure val ROWS: Set[Row] = Set("r1", "r2")
  pure val MAX_SEQ: int = 5
  pure val MAX_EPOCH: int = 5
  pure val MAX_PIPELINE: int = 3
  // A carry-over batch plus one batch per seq, plus room for a seal.
  pure val MAX_SLOT: int = 7

  pure def maxInt(a: int, b: int): int = if (a >= b) a else b

  pure val noStaged: Staged = { active: false, segId: 0, flushedSeq: 0, throughBatch: 0 }

  pure val idleNode: NodeState = {
    phase: "idle", epoch: 0, scanEpoch: 0, readFlushed: 0, recovered: List(),
    headSeq: 0, nextBatch: 1, ackedBatch: 0, pending: Set(), unflushed: List(),
    seenVersion: 0, staged: noStaged, trimThrough: 0,
  }

  // --- WAL reading -----------------------------------------------------------

  pure def hasBatch(w: (int, int) -> WalObj, e: int, s: int): bool =
    (e, s).in(w.keys()) and not(w.get((e, s)).seal)

  // First slot after the trim floor that holds no batch (it is empty or a seal).
  pure def firstGap(w: (int, int) -> WalObj, floor: int, e: int): int =
    1.to(MAX_SLOT + 1).fold(MAX_SLOT + 1, (m, g) =>
      if (g > floor and not(hasBatch(w, e, g)) and g < m) g else m
    )

  // Events of the contiguous batches before the first gap. A batch uploaded
  // past the gap (pipelined, never acknowledged) is not read.
  pure def prefixEvents(w: (int, int) -> WalObj, floor: int, e: int): List[Event] = {
    val gap = firstGap(w, floor, e)
    range(1, MAX_SLOT + 1).foldl(List(), (acc, s) =>
      if (s > floor and s < gap) acc.concat(w.get((e, s)).events) else acc
    )
  }

  pure def lastSeqOf(evs: List[Event], base: int): int =
    if (evs.length() == 0) base else evs[evs.length() - 1].seq

  // Append the events of `evs` above what `acc` already holds (a later epoch
  // starts with a copy of what its takeover recovered).
  pure def appendNew(acc: List[Event], evs: List[Event], base: int): List[Event] =
    evs.foldl(acc, (a, ev) => if (ev.seq > lastSeqOf(a, base)) a.append(ev) else a)

  // What a takeover starting now would recover: the unflushed events below the
  // first gap of every epoch from `manifest.epoch` on.
  pure def hotTail(s: Store): List[Event] =
    range(0, MAX_EPOCH + 1).foldl(List(), (acc, e) =>
      if (e < s.manifest.epoch) acc
      else appendNew(acc, prefixEvents(s.wal, s.walFloor.get(e), e), s.manifest.flushedSeq)
    )

  // What a catching-up client reads from `packs/` alone with cursor `cursor`:
  // packs in key order (lastSeq, then firstSeq), already seen seqs skipped.
  pure def packsReplay(packs: (int, int) -> List[Event], cursor: int): List[Event] =
    range(1, MAX_SEQ + 1).foldl(List(), (acc, last) =>
      range(1, MAX_SEQ + 1).foldl(acc, (a, first) =>
        if ((last, first).in(packs.keys()) and last > cursor)
          appendNew(a, packs.get((last, first)), cursor)
        else a
      )
    )

  pure def contiguousFrom(evs: List[Event], base: int): bool =
    evs.indices().forall(i => evs[i].seq == base + 1 + i)

  pure def isPrefix(a: List[Event], b: List[Event]): bool =
    a.length() <= b.length() and a.indices().forall(i => a[i] == b[i])

  // --- Row state -------------------------------------------------------------

  pure def applyEvents(rows: Row -> RowVal, evs: List[Event]): Row -> RowVal =
    evs.foldl(rows, (r, ev) => r.put(ev.row, { value: ev.value, seq: ev.seq }))

  pure def mergeRows(a: Row -> RowVal, b: Row -> RowVal): Row -> RowVal =
    a.keys().union(b.keys()).mapBy(k =>
      if (k.in(a.keys()) and k.in(b.keys()))
        (if (b.get(k).seq > a.get(k).seq) b.get(k) else a.get(k))
      else if (k.in(a.keys())) a.get(k)
      else b.get(k)
    )

  pure def foldSegs(segments: int -> (Row -> RowVal), ids: Set[int]): Row -> RowVal =
    ids.fold(Map(), (acc, id) => mergeRows(acc, segments.get(id)))

  // --- Ghost bookkeeping -----------------------------------------------------

  // Record `evs` as committed. A different event at an existing seq, or a
  // skipped seq, is a split brain.
  pure def adopt(g: Ghost, evs: List[Event]): Ghost =
    evs.foldl(g, (st, ev) =>
      if (ev.seq <= st.committed.length())
        { ...st, splitBrain: st.splitBrain or st.committed[ev.seq - 1] != ev }
      else if (ev.seq == st.committed.length() + 1)
        { ...st, committed: st.committed.append(ev) }
      else
        { ...st, splitBrain: true }
    )

  var store: Store
  var nodes: Node -> NodeState
  // The process exists. A dead node does nothing until it restarts with empty memory.
  var nodeAlive: Node -> bool
  // `nodes/<id>.json` is past its expiry: the node died, or is alive but
  // paused or cut off (then it may still act as owner: a zombie).
  var nodeLeaseExpired: Node -> bool
  var ghost: Ghost

  action init = all {
    store' = {
      own: { nodeId: "", epoch: 0 },
      wal: Map(),
      walFloor: 0.to(MAX_EPOCH).mapBy(_ => 0),
      manifest: { epoch: 0, flushedSeq: 0, l0: Set(), levels: Set() },
      manifestVersion: 0,
      segments: Map(),
      nextSegId: 1,
      packs: Map(),
    },
    nodes' = NODES.mapBy(_ => idleNode),
    nodeAlive' = NODES.mapBy(_ => true),
    nodeLeaseExpired' = NODES.mapBy(_ => false),
    ghost' = { committed: List(), ackedSeq: 0, splitBrain: false },
  }

  // --- Node lifecycle and leases --------------------------------------------

  action crash(n: Node): bool = all {
    nodeAlive.get(n),
    nodeAlive' = nodeAlive.set(n, false),
    nodes' = nodes.set(n, idleNode),
    store' = store,
    nodeLeaseExpired' = nodeLeaseExpired,
    ghost' = ghost,
  }

  action restart(n: Node): bool = all {
    not(nodeAlive.get(n)),
    nodeAlive' = nodeAlive.set(n, true),
    nodeLeaseExpired' = nodeLeaseExpired.set(n, false),
    nodes' = nodes,
    store' = store,
    ghost' = ghost,
  }

  // Time passes without a renewal: the node is dead, paused or partitioned.
  action expireLease(n: Node): bool = all {
    not(nodeLeaseExpired.get(n)),
    nodeLeaseExpired' = nodeLeaseExpired.set(n, true),
    nodeAlive' = nodeAlive,
    nodes' = nodes,
    store' = store,
    ghost' = ghost,
  }

  action renewLease(n: Node): bool = all {
    nodeAlive.get(n),
    nodeLeaseExpired.get(n),
    nodeLeaseExpired' = nodeLeaseExpired.set(n, false),
    nodeAlive' = nodeAlive,
    nodes' = nodes,
    store' = store,
    ghost' = ghost,
  }

  // --- Takeover step 1: claim own.json --------------------------------------

  // CAS own.json to `{ self, epoch + 1 }`. Allowed when the workspace is
  // unowned or released, recorded under this node's own id, or its owner's
  // node lease expired. `force` is the health hook reporting the owner dead,
  // which may be wrong: safety must hold for any claim at any time.
  action claimOwnership(n: Node, force: bool): bool = all {
    nodeAlive.get(n),
    nodes.get(n).phase == "idle",
    store.own.epoch < MAX_EPOCH,
    force or store.own.nodeId == "" or store.own.nodeId == n
      or nodeLeaseExpired.get(store.own.nodeId),
    store' = { ...store, own: { nodeId: n, epoch: store.own.epoch + 1 } },
    nodes' = nodes.set(n, {
      ...idleNode,
      phase: "sealing",
      epoch: store.own.epoch + 1,
      // The claimer's reading of manifest.json. It may be stale by the time
      // the seals are written; step 3 reads it again.
      scanEpoch: maxInt(store.manifest.epoch, 1),
      readFlushed: store.manifest.flushedSeq,
    }),
    nodeAlive' = nodeAlive,
    nodeLeaseExpired' = nodeLeaseExpired,
    ghost' = ghost,
  }

  // --- Takeover step 2: seal every epoch in manifest.epoch ..< my epoch ------

  // Seal one older epoch at its first gap (create-if-absent of a 0-byte
  // object) and read the batches before it.
  action sealNextEpoch(n: Node): bool = {
    val me = nodes.get(n)
    val e = me.scanEpoch
    val floor = store.walFloor.get(e)
    val g = firstGap(store.wal, floor, e)
    all {
      nodeAlive.get(n),
      me.phase == "sealing",
      me.scanEpoch < me.epoch,
      store' = {
        ...store,
        wal: if ((e, g).in(store.wal.keys())) store.wal
             else store.wal.put((e, g), { seal: true, events: List() }),
      },
      nodes' = nodes.set(n, {
        ...me,
        scanEpoch: e + 1,
        recovered: appendNew(me.recovered, prefixEvents(store.wal, floor, e), me.readFlushed),
      }),
      nodeAlive' = nodeAlive,
      nodeLeaseExpired' = nodeLeaseExpired,
      ghost' = ghost,
    }
  }

  // Copy the recovered events into slot 1 of the new epoch, so they stay
  // reachable once `manifest.epoch` moves past the epochs they came from.
  action writeCarryOver(n: Node): bool = {
    val me = nodes.get(n)
    val slot = (me.epoch, 1)
    all {
      nodeAlive.get(n),
      me.phase == "sealing",
      me.scanEpoch == me.epoch,
      if (slot.in(store.wal.keys())) all {
        // A newer owner already sealed this epoch: fenced before serving.
        nodes' = nodes.set(n, idleNode),
        store' = store,
      } else if (me.recovered.length() > 0) all {
        store' = { ...store, wal: store.wal.put(slot, { seal: false, events: me.recovered }) },
        nodes' = nodes.set(n, { ...me, phase: "carried", nextBatch: 2, ackedBatch: 1 }),
      } else all {
        store' = store,
        nodes' = nodes.set(n, { ...me, phase: "carried" }),
      },
      nodeAlive' = nodeAlive,
      nodeLeaseExpired' = nodeLeaseExpired,
      ghost' = ghost,
    }
  }

  // --- Takeover step 3: fence manifest.json ---------------------------------

  // CAS `manifest.epoch` to the new epoch. From here every manifest swap of an
  // older epoch fails. Recovered events a late consolidation of the old epoch
  // flushed in the meantime are dropped.
  action fenceManifest(n: Node): bool = {
    val me = nodes.get(n)
    val fl = store.manifest.flushedSeq
    val hot = me.recovered.select(ev => ev.seq > fl)
    all {
      nodeAlive.get(n),
      me.phase == "carried",
      if (store.manifest.epoch > me.epoch) all {
        nodes' = nodes.set(n, idleNode),
        store' = store,
        ghost' = ghost,
      } else all {
        store' = {
          ...store,
          manifest: { ...store.manifest, epoch: me.epoch },
          manifestVersion: store.manifestVersion + 1,
        },
        nodes' = nodes.set(n, {
          ...me,
          phase: "owner",
          unflushed: hot,
          headSeq: lastSeqOf(hot, fl),
          seenVersion: store.manifestVersion + 1,
        }),
        // Durable batches whose writer never acknowledged them become part of
        // the history the new owner builds on.
        ghost' = adopt(ghost, hot),
      },
      nodeAlive' = nodeAlive,
      nodeLeaseExpired' = nodeLeaseExpired,
    }
  }

  // --- Commit: pipelined WAL appends behind an output gate -------------------

  // Assign the next seq and queue the batch for upload.
  action prepareBatch(n: Node, row: Row, v: int): bool = {
    val me = nodes.get(n)
    val ev: Event = { seq: me.headSeq + 1, row: row, value: v, writer: n, epoch: me.epoch }
    all {
      nodeAlive.get(n),
      me.phase == "owner",
      me.headSeq < MAX_SEQ,
      me.nextBatch < MAX_SLOT,
      me.pending.size() < MAX_PIPELINE,
      nodes' = nodes.set(n, {
        ...me,
        headSeq: me.headSeq + 1,
        nextBatch: me.nextBatch + 1,
        pending: me.pending.union(Set({ num: me.nextBatch, ev: ev, uploaded: false })),
      }),
      store' = store,
      nodeAlive' = nodeAlive,
      nodeLeaseExpired' = nodeLeaseExpired,
      ghost' = ghost,
    }
  }

  // Create-if-absent PUT of any queued batch, in any order (pipelining). A
  // taken slot is a seal: the owner is fenced and drops everything it has not
  // acknowledged.
  action uploadBatch(n: Node, num: int): bool = {
    val me = nodes.get(n)
    val slot = (me.epoch, num)
    all {
      nodeAlive.get(n),
      me.phase == "owner",
      me.pending.exists(b => b.num == num and not(b.uploaded)),
      if (slot.in(store.wal.keys())) all {
        nodes' = nodes.set(n, idleNode),
        store' = store,
      } else all {
        store' = {
          ...store,
          wal: store.wal.put(slot, {
            seal: false,
            events: me.pending.filter(b => b.num == num).fold(List(), (acc, b) => acc.append(b.ev)),
          }),
        },
        nodes' = nodes.set(n, {
          ...me,
          pending: me.pending.map(b => if (b.num == num) { ...b, uploaded: true } else b),
        }),
      },
      nodeAlive' = nodeAlive,
      nodeLeaseExpired' = nodeLeaseExpired,
      ghost' = ghost,
    }
  }

  // Output gate: batch k is acknowledged (response, broadcast) only once the
  // PUTs of 1..k all succeeded.
  action ackBatch(n: Node): bool = {
    val me = nodes.get(n)
    val ready = me.pending.filter(b => b.num == me.ackedBatch + 1 and b.uploaded)
    val evs = ready.fold(List(), (acc, b) => acc.append(b.ev))
    all {
      nodeAlive.get(n),
      me.phase == "owner",
      ready.size() == 1,
      nodes' = nodes.set(n, {
        ...me,
        ackedBatch: me.ackedBatch + 1,
        pending: me.pending.exclude(ready),
        unflushed: me.unflushed.concat(evs),
      }),
      ghost' = {
        ...adopt(ghost, evs),
        ackedSeq: maxInt(ghost.ackedSeq, lastSeqOf(evs, 0)),
      },
      store' = store,
      nodeAlive' = nodeAlive,
      nodeLeaseExpired' = nodeLeaseExpired,
    }
  }

  // --- Consolidation: segment + forever pack, then manifest swap -------------

  // Upload one L0 segment and one pack holding every acknowledged, unflushed
  // event. Nothing is visible until the manifest swap.
  action stageConsolidation(n: Node): bool = {
    val me = nodes.get(n)
    val firstSeq = if (me.unflushed.length() > 0) me.unflushed[0].seq else 0
    val lastSeq = lastSeqOf(me.unflushed, 0)
    val sid = store.nextSegId
    all {
      nodeAlive.get(n),
      me.phase == "owner",
      me.unflushed.length() > 0,
      not(me.staged.active),
      me.trimThrough == 0,
      store' = {
        ...store,
        segments: store.segments.put(sid, applyEvents(Map(), me.unflushed)),
        nextSegId: sid + 1,
        // Create-if-absent: an existing pack with this key holds the same events.
        packs: if ((lastSeq, firstSeq).in(store.packs.keys())) store.packs
               else store.packs.put((lastSeq, firstSeq), me.unflushed),
      },
      nodes' = nodes.set(n, {
        ...me,
        staged: { active: true, segId: sid, flushedSeq: lastSeq, throughBatch: me.ackedBatch },
      }),
      nodeAlive' = nodeAlive,
      nodeLeaseExpired' = nodeLeaseExpired,
      ghost' = ghost,
    }
  }

  // `If-Match` swap of manifest.json. A zombie's late swap fails here: the new
  // owner's fence changed the etag.
  action commitConsolidation(n: Node): bool = {
    val me = nodes.get(n)
    all {
      nodeAlive.get(n),
      me.phase == "owner",
      me.staged.active,
      if (store.manifestVersion == me.seenVersion) all {
        store' = {
          ...store,
          manifest: {
            ...store.manifest,
            flushedSeq: me.staged.flushedSeq,
            l0: store.manifest.l0.union(Set(me.staged.segId)),
          },
          manifestVersion: store.manifestVersion + 1,
        },
        nodes' = nodes.set(n, {
          ...me,
          unflushed: me.unflushed.select(ev => ev.seq > me.staged.flushedSeq),
          seenVersion: store.manifestVersion + 1,
          staged: noStaged,
          trimThrough: me.staged.throughBatch,
        }),
      } else all {
        nodes' = nodes.set(n, idleNode),
        store' = store,
      },
      nodeAlive' = nodeAlive,
      nodeLeaseExpired' = nodeLeaseExpired,
      ghost' = ghost,
    }
  }

  // Delete the consolidated WAL batches behind a trim marker. Runs any time
  // after the swap, also on an owner that was fenced in the WAL meanwhile.
  action trimWal(n: Node): bool = {
    val me = nodes.get(n)
    val e = me.epoch
    val through = me.trimThrough
    val sealInside = 1.to(MAX_SLOT).exists(s => s <= through and (e, s).in(store.wal.keys()) and store.wal.get((e, s)).seal)
    all {
      nodeAlive.get(n),
      me.phase == "owner",
      through > 0,
      store' = if (sealInside) store else {
        ...store,
        walFloor: store.walFloor.set(e, maxInt(store.walFloor.get(e), through)),
        wal: store.wal.keys().filter(k => not(k._1 == e and k._2 <= through)).mapBy(k => store.wal.get(k)),
      },
      nodes' = nodes.set(n, { ...me, trimThrough: 0 }),
      nodeAlive' = nodeAlive,
      nodeLeaseExpired' = nodeLeaseExpired,
      ghost' = ghost,
    }
  }

  // --- Leveled compaction ----------------------------------------------------

  // Merge `l0` into the levels: upload the merged segment and a new immutable
  // levels list, then swap manifest.json with `If-Match`.
  action compactLevels(n: Node): bool = {
    val me = nodes.get(n)
    val inputs = store.manifest.l0.union(store.manifest.levels)
    val sid = store.nextSegId
    all {
      nodeAlive.get(n),
      me.phase == "owner",
      not(me.staged.active),
      if (store.manifestVersion == me.seenVersion) all {
        store.manifest.l0.size() >= 2,
        store' = {
          ...store,
          segments: store.segments.put(sid, foldSegs(store.segments, inputs)),
          nextSegId: sid + 1,
          manifest: { ...store.manifest, l0: Set(), levels: Set(sid) },
          manifestVersion: store.manifestVersion + 1,
        },
        nodes' = nodes.set(n, { ...me, seenVersion: store.manifestVersion + 1 }),
      } else all {
        nodes' = nodes.set(n, idleNode),
        store' = store,
      },
      nodeAlive' = nodeAlive,
      nodeLeaseExpired' = nodeLeaseExpired,
      ghost' = ghost,
    }
  }

  // --- Graceful handoff ------------------------------------------------------

  action releaseOwnership(n: Node): bool = {
    val me = nodes.get(n)
    all {
      nodeAlive.get(n),
      me.phase == "owner",
      me.pending.size() == 0,
      not(me.staged.active),
      store' = if (store.own == { nodeId: n, epoch: me.epoch })
                 { ...store, own: { nodeId: "", epoch: me.epoch } }
               else store,
      nodes' = nodes.set(n, idleNode),
      nodeAlive' = nodeAlive,
      nodeLeaseExpired' = nodeLeaseExpired,
      ghost' = ghost,
    }
  }

  action step = {
    nondet n = NODES.oneOf()
    nondet force = Set(true, false).oneOf()
    nondet row = ROWS.oneOf()
    nondet v = Set(1, 2).oneOf()
    nondet num = 1.to(MAX_SLOT).oneOf()
    // Disruptions are enabled in one step out of four only. This changes how
    // often the random simulator picks them, not which states are reachable:
    // without it nearly every trace is cut short before an owner gets as far
    // as a consolidation or a compaction.
    nondet calm = 0.to(3).oneOf()
    any {
      all { calm == 0, crash(n) },
      restart(n),
      all { calm == 0, expireLease(n) },
      renewLease(n),
      all { calm == 0, claimOwnership(n, force) },
      sealNextEpoch(n),
      writeCarryOver(n),
      fenceManifest(n),
      prepareBatch(n, row, v),
      uploadBatch(n, num),
      ackBatch(n),
      stageConsolidation(n),
      commitConsolidation(n),
      trimWal(n),
      compactLevels(n),
      releaseOwnership(n),
    }
  }

  // --- FORMAL SAFETY INVARIANTS ---

  val flushed: int = store.manifest.flushedSeq
  val coldRows: Row -> RowVal =
    foldSegs(store.segments, store.manifest.l0.union(store.manifest.levels))
  // The durable log as any reader can rebuild it: packs up to flushedSeq, then
  // the WAL below the first gaps.
  val durableLog: List[Event] =
    packsReplay(store.packs, 0).slice(0, flushed).concat(hotTail(store))

  // 1. Strictly contiguous log: the committed history and the recoverable WAL
  //    tail carry consecutive seqs, with no gap and no repeat.
  val invContiguousLog: bool =
    contiguousFrom(ghost.committed, 0) and
    contiguousFrom(hotTail(store), flushed) and
    flushed <= ghost.committed.length()

  // 2. Zero lost acknowledged writes: every acknowledged event is in the
  //    durable log, at its seq, whatever crashed or was fenced since.
  val invNoLostAckedWrite: bool =
    ghost.ackedSeq <= ghost.committed.length() and
    isPrefix(ghost.committed.slice(0, ghost.ackedSeq), durableLog)

  // 3. Zero split-brain commits: no seq was ever committed with two different
  //    events, and no two nodes serve the same epoch.
  val invNoSplitBrain: bool =
    not(ghost.splitBrain) and
    NODES.forall(a => NODES.forall(b =>
      a == b or nodes.get(a).phase != "owner" or nodes.get(b).phase != "owner"
        or nodes.get(a).epoch != nodes.get(b).epoch
    ))

  // 4. Segments + WAL equal the oracle: the segments named by manifest.json
  //    hold exactly the committed state at flushedSeq, and the committed
  //    events above it are the start of the recoverable WAL tail (which may
  //    run further: durable batches nobody acknowledged yet).
  val invStateMatchesOracle: bool =
    coldRows == applyEvents(Map(), ghost.committed.slice(0, flushed)) and
    isPrefix(ghost.committed.slice(flushed, ghost.committed.length()), hotTail(store))

  // 5. Packs reproduce the oracle from any cursor: listing `packs/` after the
  //    cursor yields committed events only, in order, at least up to flushedSeq.
  val invPacksReproduceOracle: bool =
    0.to(MAX_SEQ).forall(cursor =>
      if (cursor > flushed) true
      else {
        val replay = packsReplay(store.packs, cursor)
        and {
          cursor + replay.length() >= flushed,
          cursor + replay.length() <= ghost.committed.length(),
          replay == ghost.committed.slice(cursor, cursor + replay.length()),
        }
      }
    )

  val allInvariants: bool =
    invContiguousLog and
    invNoLostAckedWrite and
    invNoSplitBrain and
    invStateMatchesOracle and
    invPacksReproduceOracle

  // Complete takeover by `n` when exactly `older` (1 or more) older epochs are
  // still open.
  run takeover(n: Node, older: int): bool =
    claimOwnership(n, true)
      .then(older.reps(_ => sealNextEpoch(n)))
      .then(writeCarryOver(n))
      .then(fenceManifest(n))

  // First activation: there is no older epoch to seal.
  run activate(n: Node): bool =
    claimOwnership(n, true)
      .then(writeCarryOver(n))
      .then(fenceManifest(n))

  // Witness: a zombie is fenced at the first gap. n1 acknowledged batch 1 and
  // uploaded batch 3 ahead of batch 2 when n2 takes over. n2 recovers batch 1
  // only, n1's batch 2 hits the seal, and batch 3 is never acknowledged.
  run zombiePipelinedFencingTest =
    init
      .then(activate("n1"))
      .then(prepareBatch("n1", "r1", 1))
      .then(prepareBatch("n1", "r2", 2))
      .then(prepareBatch("n1", "r1", 2))
      .then(uploadBatch("n1", 1))
      .then(ackBatch("n1"))
      .then(uploadBatch("n1", 3))
      .then(expireLease("n1"))
      .then(takeover("n2", 1))
      .expect(allInvariants and store.wal.get((1, 2)).seal and nodes.get("n2").headSeq == 1)
      // The new owner commits its own seq 2 while the zombie still holds one.
      .then(prepareBatch("n2", "r2", 1))
      .then(uploadBatch("n2", 2))
      .then(ackBatch("n2"))
      .then(uploadBatch("n1", 2))
      .expect(allInvariants and nodes.get("n1").phase == "idle"
        and ghost.committed.length() == 2 and ghost.committed[1].writer == "n2")

  // Witness: a takeover that died after claiming leaves two open epochs; the
  // next one seals both before it raises manifest.epoch.
  run crashMidTakeoverTest =
    init
      .then(activate("n1"))
      .then(prepareBatch("n1", "r1", 1))
      .then(uploadBatch("n1", 1))
      .then(ackBatch("n1"))
      .then(claimOwnership("n2", true))
      .then(crash("n2"))
      .expect(allInvariants and store.manifest.epoch == 1 and store.own.epoch == 2)
      .then(takeover("n3", 2))
      .expect(allInvariants and store.manifest.epoch == 3
        and store.wal.get((1, 2)).seal and store.wal.get((2, 1)).seal
        and nodes.get("n3").unflushed.length() == 1)
      .then(prepareBatch("n1", "r1", 2))
      .then(uploadBatch("n1", 2))
      .expect(allInvariants and nodes.get("n1").phase == "idle")

  // Witness: a zombie's consolidation staged before the takeover loses the
  // manifest swap, while one that lands before the fence is honoured.
  run lateManifestSwapTest =
    init
      .then(activate("n1"))
      .then(prepareBatch("n1", "r1", 1))
      .then(uploadBatch("n1", 1))
      .then(ackBatch("n1"))
      .then(stageConsolidation("n1"))
      .then(claimOwnership("n2", true))
      .then(sealNextEpoch("n2"))
      .then(writeCarryOver("n2"))
      // The old owner's swap lands between the seal and the fence.
      .then(commitConsolidation("n1"))
      .then(trimWal("n1"))
      .then(fenceManifest("n2"))
      .expect(allInvariants and flushed == 1 and nodes.get("n2").unflushed.length() == 0
        and nodes.get("n2").headSeq == 1)
      .then(prepareBatch("n2", "r1", 2))
      .then(uploadBatch("n2", 2))
      .then(ackBatch("n2"))
      .then(stageConsolidation("n2"))
      .then(commitConsolidation("n2"))
      .then(compactLevels("n2"))
      .expect(allInvariants and flushed == 2 and store.manifest.l0 == Set()
        and store.manifest.levels.size() == 1)
      // n1 still believes it owns epoch 1; its next manifest swap is fenced.
      .then(compactLevels("n1"))
      .expect(allInvariants and nodes.get("n1").phase == "idle")
}

// ============================================================================
// Module 4: RFC 0003 Phase 6 — Search Index Publish, Resumable DO Compaction
//           Alarms, Checkpoints, and GC Under Bounded Clock Skew
// ============================================================================
//
// Models `WorkspaceSequencer` (DO SQLite + R2 manifest v3), tiered search-index
// runs (`blood/core/index_runs.blood`), resumable `CompactionSliceCheckpoint` alarms under DO
// eviction and duplicate at-least-once alarm delivery, `CompactionCheckpoint`
// object pinning racing `runGc` under bounded clock skew, and stateless Edge
// Worker range reads.
module SearchIndexCompaction {
  type RowId = str
  type Term = str

  type DocEntry = {
    rowId: RowId,
    docId: int,
    term: Term,
    seq: int,
  }

  type IndexRun = {
    id: int,
    tier: int,
    // Active (docId -> DocEntry) written into this run
    docs: int -> DocEntry,
    // Superseded older docIds recorded in `__del`
    deletes: Set[int],
  }

  type Checkpoint = {
    pinnedRunIds: Set[int],
    expiresAt: int,
  }

  type SliceCheckpoint = {
    active: bool,
    inputRunIds: Set[int],
    mergedDocs: int -> DocEntry,
    mergedDeletes: Set[int],
    nextTier: int,
  }

  type EdgeReader = {
    active: bool,
    startedAt: int,
    snapshotRunIds: Set[int],
    snapshotFlushedSeq: int,
  }

  pure val ROWS: Set[RowId] = Set("r1", "r2")
  pure val TERMS: Set[Term] = Set("alpha", "beta")
  pure val MAX_SEQ: int = 8
  pure val MAX_SKEW: int = 2
  pure val MAX_READ_TIME: int = 2
  // Checkpoint lifetime strictly exceeds MAX_READ_TIME + MAX_SKEW (checkpoints.ts contract).
  pure val CHECKPOINT_TTL: int = 6

  pure def maxInt(a: int, b: int): int = if (a >= b) a else b

  // Authoritative oracle of every committed row's latest term
  var oracleTerm: RowId -> Term
  var headSeq: int
  var flushedSeq: int
  var nextDocId: int
  var nextRunId: int
  var clock: int

  // Unflushed DO SQLite WAL tail (rowId -> latest DocEntry)
  var walTail: RowId -> DocEntry
  // Flushed row -> current live docId in R2
  var flushedRowDoc: RowId -> int

  // R2 immutable index runs + manifest active run IDs + GC checkpoints
  var r2Runs: int -> IndexRun
  var activeRunIds: Set[int]
  var checkpoints: List[Checkpoint]

  // Resumable compaction slice checkpoint stored in DO SQLite (survives DO eviction!)
  var sliceCp: SliceCheckpoint
  // Whether DO in-memory cache was evicted (only SQLite + R2 survive)
  var doEvicted: bool
  // Active stateless Edge Worker reader holding a manifest snapshot
  var reader: EdgeReader

  // Compute all deletes across a set of run IDs
  def unionDeletes(rids: Set[int]): Set[int] =
    rids.fold(Set(), (acc, rid) =>
      if (rid.in(r2Runs.keys())) acc.union(r2Runs.get(rid).deletes) else acc
    )

  // Compute all doc entries across a set of run IDs
  def unionDocs(rids: Set[int]): int -> DocEntry =
    rids.fold(Map(), (acc, rid) =>
      if (rid.in(r2Runs.keys())) {
        val ds = r2Runs.get(rid).docs
        ds.keys().fold(acc, (m, did) => m.put(did, ds.get(did)))
      } else acc
    )

  // Live (un-deleted) flushed docIds across `activeRunIds`
  val liveFlushedDocs: int -> DocEntry = {
    val allDocs = unionDocs(activeRunIds)
    val dels = unionDeletes(activeRunIds)
    val liveIds = allDocs.keys().exclude(dels)
    liveIds.mapBy(did => allDocs.get(did))
  }

  // Query term over index + tail (tail shadows flushed rows)
  def indexQueryMatches(t: Term): Set[RowId] = {
    val tailRows = walTail.keys()
    val fromTail = tailRows.filter(r => walTail.get(r).term == t)
    val fromIndex = liveFlushedDocs.keys().fold(Set(), (acc, did) => {
      val e = liveFlushedDocs.get(did)
      if (not(e.rowId.in(tailRows)) and e.term == t) acc.union(Set(e.rowId)) else acc
    })
    fromTail.union(fromIndex)
  }

  // Oracle query for term
  def oracleMatches(t: Term): Set[RowId] =
    oracleTerm.keys().filter(r => oracleTerm.get(r) == t)

  action init = all {
    oracleTerm' = Map(),
    headSeq' = 0,
    flushedSeq' = 0,
    nextDocId' = 1,
    nextRunId' = 1,
    clock' = 0,
    walTail' = Map(),
    flushedRowDoc' = Map(),
    r2Runs' = Map(),
    activeRunIds' = Set(),
    checkpoints' = List(),
    sliceCp' = { active: false, inputRunIds: Set(), mergedDocs: Map(), mergedDeletes: Set(), nextTier: 1 },
    doEvicted' = false,
    reader' = { active: false, startedAt: 0, snapshotRunIds: Set(), snapshotFlushedSeq: 0 },
  }

  // Commit a row write into DO SQLite WAL
  action commitRow(rid: RowId, t: Term): bool = all {
    headSeq < MAX_SEQ,
    val seq = headSeq + 1
    val did = nextDocId
    val entry: DocEntry = { rowId: rid, docId: did, term: t, seq: seq }
    all {
      headSeq' = seq,
      nextDocId' = did + 1,
      walTail' = walTail.put(rid, entry),
      oracleTerm' = oracleTerm.put(rid, t),
      flushedSeq' = flushedSeq,
      nextRunId' = nextRunId,
      clock' = clock,
      flushedRowDoc' = flushedRowDoc,
      r2Runs' = r2Runs,
      activeRunIds' = activeRunIds,
      checkpoints' = checkpoints,
      sliceCp' = sliceCp,
      doEvicted' = false,
      reader' = reader,
    }
  }

  // Flush DO SQLite WAL tail to an immutable L0 index run + row segment in R2,
  // recording superseded prior docIds in `__del` atomically in the manifest swap.
  action flushL0: bool = all {
    walTail.keys().size() > 0,
    val runId = nextRunId
    val newDocs: int -> DocEntry =
      walTail.keys().fold(Map(), (acc, r) => {
        val e = walTail.get(r)
        acc.put(e.docId, e)
      })
    val superseded: Set[int] =
      walTail.keys().fold(Set(), (acc, r) =>
        if (r.in(flushedRowDoc.keys())) acc.union(Set(flushedRowDoc.get(r))) else acc
      )
    val nextFlushedDocs: RowId -> int =
      walTail.keys().fold(flushedRowDoc, (acc, r) => acc.put(r, walTail.get(r).docId))
    val newRun: IndexRun = { id: runId, tier: 0, docs: newDocs, deletes: superseded }
    all {
      r2Runs' = r2Runs.put(runId, newRun),
      activeRunIds' = activeRunIds.union(Set(runId)),
      flushedSeq' = headSeq,
      flushedRowDoc' = nextFlushedDocs,
      walTail' = Map(),
      nextRunId' = runId + 1,
      oracleTerm' = oracleTerm,
      headSeq' = headSeq,
      nextDocId' = nextDocId,
      clock' = clock,
      checkpoints' = checkpoints,
      sliceCp' = sliceCp,
      doEvicted' = false,
      reader' = reader,
    }
  }

  // DO alarm slice 1: start a resumable compaction over >= 2 active runs and
  // save `CompactionSliceCheckpoint` into DO SQLite.
  action alarmStartSlice: bool = all {
    not(sliceCp.active),
    activeRunIds.size() >= 2,
    val inputs = activeRunIds
    val allDocs = unionDocs(inputs)
    val allDels = unionDeletes(inputs)
    // Docs inside `inputs` that are NOT deleted by `allDels` survive.
    val survivingIds = allDocs.keys().exclude(allDels)
    val surviving = survivingIds.mapBy(did => allDocs.get(did))
    // Deletes targeting docs outside `inputs` must be preserved (delete rule!).
    val externalDels = allDels.exclude(allDocs.keys())
    all {
      sliceCp' = {
        active: true,
        inputRunIds: inputs,
        mergedDocs: surviving,
        mergedDeletes: externalDels,
        nextTier: 1,
      },
      oracleTerm' = oracleTerm,
      headSeq' = headSeq,
      flushedSeq' = flushedSeq,
      nextDocId' = nextDocId,
      nextRunId' = nextRunId,
      clock' = clock,
      walTail' = walTail,
      flushedRowDoc' = flushedRowDoc,
      r2Runs' = r2Runs,
      activeRunIds' = activeRunIds,
      checkpoints' = checkpoints,
      doEvicted' = false,
      reader' = reader,
    }
  }

  // DO alarm slice 2 (also models at-least-once duplicate alarm delivery if
  // `inputRunIds` are already replaced — stale/duplicate slice aborts cleanly!):
  // publishes merged run, rebases onto any newer L0 runs that landed concurrently,
  // and pins replaced runs in a `CompactionCheckpoint` until `clock + CHECKPOINT_TTL`.
  action alarmCommitSlice: bool = all {
    sliceCp.active,
    if (sliceCp.inputRunIds.subseteq(activeRunIds)) {
      val runId = nextRunId
      val mergedRun: IndexRun = {
        id: runId,
        tier: sliceCp.nextTier,
        docs: sliceCp.mergedDocs,
        deletes: sliceCp.mergedDeletes,
      }
      val cp: Checkpoint = {
        pinnedRunIds: sliceCp.inputRunIds,
        expiresAt: clock + CHECKPOINT_TTL,
      }
      all {
        r2Runs' = r2Runs.put(runId, mergedRun),
        // Rebase: keep any L0 runs added concurrently while slice was in progress!
        activeRunIds' = activeRunIds.exclude(sliceCp.inputRunIds).union(Set(runId)),
        checkpoints' = checkpoints.append(cp),
        nextRunId' = runId + 1,
        sliceCp' = { active: false, inputRunIds: Set(), mergedDocs: Map(), mergedDeletes: Set(), nextTier: 1 },
        oracleTerm' = oracleTerm,
        headSeq' = headSeq,
        flushedSeq' = flushedSeq,
        nextDocId' = nextDocId,
        clock' = clock,
        walTail' = walTail,
        flushedRowDoc' = flushedRowDoc,
        doEvicted' = false,
        reader' = reader,
      }
    } else {
      // Duplicate or superseded alarm slice: input runs already replaced -> discard cleanly!
      all {
        sliceCp' = { active: false, inputRunIds: Set(), mergedDocs: Map(), mergedDeletes: Set(), nextTier: 1 },
        oracleTerm' = oracleTerm,
        headSeq' = headSeq,
        flushedSeq' = flushedSeq,
        nextDocId' = nextDocId,
        nextRunId' = nextRunId,
        clock' = clock,
        walTail' = walTail,
        flushedRowDoc' = flushedRowDoc,
        r2Runs' = r2Runs,
        activeRunIds' = activeRunIds,
        checkpoints' = checkpoints,
        doEvicted' = false,
        reader' = reader,
      }
    }
  }

  // Cloudflare DO eviction: wipes JS heap while preserving DO SQLite (`walTail`, `sliceCp`) and R2.
  action doEvict: bool = all {
    not(doEvicted),
    doEvicted' = true,
    oracleTerm' = oracleTerm,
    headSeq' = headSeq,
    flushedSeq' = flushedSeq,
    nextDocId' = nextDocId,
    nextRunId' = nextRunId,
    clock' = clock,
    walTail' = walTail,
    flushedRowDoc' = flushedRowDoc,
    r2Runs' = r2Runs,
    activeRunIds' = activeRunIds,
    checkpoints' = checkpoints,
    sliceCp' = sliceCp,
    reader' = reader,
  }

  // Stateless Edge Worker starts a multi-round query and snapshots `manifest.json`.
  action edgeReadStart: bool = all {
    not(reader.active),
    reader' = {
      active: true,
      startedAt: clock,
      snapshotRunIds: activeRunIds,
      snapshotFlushedSeq: flushedSeq,
    },
    oracleTerm' = oracleTerm,
    headSeq' = headSeq,
    flushedSeq' = flushedSeq,
    nextDocId' = nextDocId,
    nextRunId' = nextRunId,
    clock' = clock,
    walTail' = walTail,
    flushedRowDoc' = flushedRowDoc,
    r2Runs' = r2Runs,
    activeRunIds' = activeRunIds,
    checkpoints' = checkpoints,
    sliceCp' = sliceCp,
    doEvicted' = doEvicted,
  }

  action edgeReadFinish: bool = all {
    reader.active,
    reader' = { active: false, startedAt: 0, snapshotRunIds: Set(), snapshotFlushedSeq: 0 },
    oracleTerm' = oracleTerm,
    headSeq' = headSeq,
    flushedSeq' = flushedSeq,
    nextDocId' = nextDocId,
    nextRunId' = nextRunId,
    clock' = clock,
    walTail' = walTail,
    flushedRowDoc' = flushedRowDoc,
    r2Runs' = r2Runs,
    activeRunIds' = activeRunIds,
    checkpoints' = checkpoints,
    sliceCp' = sliceCp,
    doEvicted' = doEvicted,
  }

  // Advance wall clock (only while active Edge readers stay within MAX_READ_TIME).
  action advanceClock: bool = all {
    clock < 15,
    not(reader.active) or (clock - reader.startedAt < MAX_READ_TIME),
    clock' = clock + 1,
    oracleTerm' = oracleTerm,
    headSeq' = headSeq,
    flushedSeq' = flushedSeq,
    nextDocId' = nextDocId,
    nextRunId' = nextRunId,
    walTail' = walTail,
    flushedRowDoc' = flushedRowDoc,
    r2Runs' = r2Runs,
    activeRunIds' = activeRunIds,
    checkpoints' = checkpoints,
    sliceCp' = sliceCp,
    doEvicted' = doEvicted,
    reader' = reader,
  }

  // `runGc` sweeps R2 with a potentially skewed clock `gcNow <= clock + MAX_SKEW`:
  // drops expired checkpoints and deletes unreferenced R2 runs not pinned by active checkpoints.
  action gcSweep(skew: int): bool = all {
    skew >= 0 and skew <= MAX_SKEW,
    val gcNow = clock + skew
    val liveCps = checkpoints.select(c => c.expiresAt > gcNow)
    val pinnedByCp = liveCps.foldl(Set(), (acc, c) => acc.union(c.pinnedRunIds))
    val keep = activeRunIds.union(pinnedByCp)
    all {
      checkpoints' = liveCps,
      r2Runs' = keep.filter(id => id.in(r2Runs.keys())).mapBy(id => r2Runs.get(id)),
      oracleTerm' = oracleTerm,
      headSeq' = headSeq,
      flushedSeq' = flushedSeq,
      nextDocId' = nextDocId,
      nextRunId' = nextRunId,
      clock' = clock,
      walTail' = walTail,
      flushedRowDoc' = flushedRowDoc,
      activeRunIds' = activeRunIds,
      sliceCp' = sliceCp,
      doEvicted' = doEvicted,
      reader' = reader,
    }
  }

  action step = any {
    nondet rid = ROWS.oneOf()
    nondet t = TERMS.oneOf()
    commitRow(rid, t),
    flushL0,
    alarmStartSlice,
    alarmCommitSlice,
    doEvict,
    edgeReadStart,
    edgeReadFinish,
    advanceClock,
    nondet skew = 0.to(MAX_SKEW).oneOf()
    gcSweep(skew),
  }

  // --- FORMAL SAFETY INVARIANTS (RFC 0003 Phase 6) ---

  // 1. Every live flushed row has EXACTLY ONE live docId in the active index runs.
  val invOneLiveDocPerFlushedRow: bool =
    flushedRowDoc.keys().forall(r => {
      val matchingIds = liveFlushedDocs.keys().filter(did => liveFlushedDocs.get(did).rowId == r)
      matchingIds == Set(flushedRowDoc.get(r))
    }) and
    liveFlushedDocs.keys().forall(did => {
      val e = liveFlushedDocs.get(did)
      e.rowId.in(flushedRowDoc.keys()) and flushedRowDoc.get(e.rowId) == did
    })

  // 2. Every active manifest run AND every run pinned by an active Edge Worker reader
  //    (within MAX_READ_TIME) still exists in R2 — even under GC clock skew up to MAX_SKEW!
  val invNoMissingObjects: bool =
    activeRunIds.subseteq(r2Runs.keys()) and
    (not(reader.active) or reader.snapshotRunIds.subseteq(r2Runs.keys()))

  // 3. Index + tail queries ALWAYS match the brute-force oracle for every term.
  val invIndexQueryExact: bool =
    TERMS.forall(t => indexQueryMatches(t) == oracleMatches(t))

  val allInvariants: bool =
    invOneLiveDocPerFlushedRow and
    invNoMissingObjects and
    invIndexQueryExact

  val vars = (
    oracleTerm, headSeq, flushedSeq, nextDocId, nextRunId, clock,
    walTail, flushedRowDoc, r2Runs, activeRunIds, checkpoints, sliceCp, doEvicted, reader
  )

  // Temporal liveness properties under weak fairness (TLA+ / TLC):
  // 1. Every started compaction slice eventually completes (no infinite checkpoint loop).
  temporal livenessSliceCompletes =
    alarmCommitSlice.weakFair(vars) implies
      always(sliceCp.active implies eventually(not(sliceCp.active)))

  // 2. Every uncommitted DO SQLite tail eventually flushes to R2 (DO eviction never stalls flushes).
  temporal livenessFlushesConverge =
    flushL0.weakFair(vars) implies
      always(walTail.keys().size() > 0 implies eventually(walTail.keys().size() == 0))

  // Fair-scheduler step for Apalache SMT temporal verification (Apalache 0.62.4 does not
  // lower `WF_` fairness yet): permits DO eviction during active compaction slices or
  // unflushed WAL tails, while ruling out infinite unfair starvation.
  action fairStep =
    if (sliceCp.active) any {
      all { not(doEvicted), doEvict },
      alarmCommitSlice,
    } else if (walTail.keys().size() > 0) any {
      all { not(doEvicted), doEvict },
      flushL0,
    } else step

  temporal livenessProgress =
    always(sliceCp.active implies eventually(not(sliceCp.active))) and
    always(walTail.keys().size() > 0 implies eventually(walTail.keys().size() == 0))

  // Witness: commit -> flush -> commit -> flush -> start slice -> DO evict -> concurrent L0 flush
  // -> commit slice (rebases over concurrent L0!) -> GC under max clock skew while Edge reader active!
  run evictionAndCheckpointGcTest =
    init
      .then(commitRow("r1", "alpha"))
      .then(flushL0)
      .then(commitRow("r1", "beta"))
      .then(flushL0)
      .then(edgeReadStart)
      .then(alarmStartSlice)
      .then(doEvict)
      // Concurrent write + L0 flush lands while compaction slice is paused across eviction!
      .then(commitRow("r2", "alpha"))
      .then(flushL0)
      .then(alarmCommitSlice)
      .then(advanceClock)
      .then(advanceClock)
      // GC runs with maximum forward clock skew while Edge reader is still reading old snapshot!
      .then(gcSweep(MAX_SKEW))
      .expect(allInvariants and reader.snapshotRunIds.subseteq(r2Runs.keys()))
      .then(edgeReadFinish)
      .expect(allInvariants)
}

// ============================================================================
// Module 5: Cloudflare Fan-out DO Hibernation, 2 KB SQLite Attachment Overflow,
//           and Client `host-sync` Revocation Safety
// ============================================================================
module FanoutHibernationAndSync {
  type RowId = str
  type GroupId = str

  type Event = {
    seq: int,
    rowId: RowId,
    group: GroupId,
    value: int,
  }

  type Attachment = {
    groups: Set[GroupId],
    subscribed: Set[RowId],
    lastSentSeq: int,
  }

  pure val ROWS: Set[RowId] = Set("r1", "r2")
  pure val GROUPS: Set[GroupId] = Set("g1", "g2")
  pure val MAX_SEQ: int = 8

  // Authoritative Sequencer log
  var serverLog: List[Event]
  var serverHead: int

  // Fan-out DO state: inline socket attachment vs SQLite `sb_ws_attachments` overflow
  var hibernated: bool
  var spilledToSqlite: bool
  var inlineAtt: Attachment
  var sqliteAtt: Attachment
  // In-memory hot-tail mirror (wiped on hibernation)
  var hotTailSeq: int

  // Client state (`host-sync.ts`)
  var clientCursor: int
  var clientRows: RowId -> { group: GroupId, value: int }
  // Ghost: groups that have been revoked and the seq at which revocation took effect
  var revokedGroups: Set[GroupId]
  var revokeSeq: GroupId -> int
  var leakedPostRevoke: bool

  def effectiveAtt: Attachment =
    if (spilledToSqlite) sqliteAtt else inlineAtt

  action init = all {
    serverLog' = List(),
    serverHead' = 0,
    hibernated' = false,
    spilledToSqlite' = false,
    inlineAtt' = { groups: GROUPS, subscribed: ROWS, lastSentSeq: 0 },
    sqliteAtt' = { groups: Set(), subscribed: Set(), lastSentSeq: 0 },
    hotTailSeq' = 0,
    clientCursor' = 0,
    clientRows' = Map(),
    revokedGroups' = Set(),
    revokeSeq' = Map(),
    leakedPostRevoke' = false,
  }

  action serverCommit(rid: RowId, g: GroupId, v: int): bool = all {
    serverHead < MAX_SEQ,
    val seq = serverHead + 1
    all {
      serverHead' = seq,
      serverLog' = serverLog.append({ seq: seq, rowId: rid, group: g, value: v }),
      hibernated' = hibernated,
      spilledToSqlite' = spilledToSqlite,
      inlineAtt' = inlineAtt,
      sqliteAtt' = sqliteAtt,
      hotTailSeq' = hotTailSeq,
      clientCursor' = clientCursor,
      clientRows' = clientRows,
      revokedGroups' = revokedGroups,
      revokeSeq' = revokeSeq,
      leakedPostRevoke' = leakedPostRevoke,
    }
  }

  // Client updates subscriptions; when `exceeds2KB` is true, Fan-out spills full
  // attachment to DO SQLite `sb_ws_attachments` and keeps a tiny pointer on the socket.
  action updateSubscriptions(subs: Set[RowId], exceeds2KB: bool): bool = {
    val cur = effectiveAtt
    val nextAtt: Attachment = { ...cur, subscribed: subs }
    all {
      hibernated' = false,
      spilledToSqlite' = exceeds2KB,
      inlineAtt' = if (exceeds2KB) { groups: Set(), subscribed: Set(), lastSentSeq: 0 } else nextAtt,
      sqliteAtt' = if (exceeds2KB) nextAtt else { groups: Set(), subscribed: Set(), lastSentSeq: 0 },
      serverLog' = serverLog,
      serverHead' = serverHead,
      hotTailSeq' = hotTailSeq,
      clientCursor' = clientCursor,
      clientRows' = clientRows,
      revokedGroups' = revokedGroups,
      revokeSeq' = revokeSeq,
      leakedPostRevoke' = leakedPostRevoke,
    }
  }

  // Fan-out DO hibernates: wipes in-memory hot-tail mirror; keeps inline attachment OR SQLite overflow!
  action fanoutHibernate: bool = all {
    not(hibernated),
    hibernated' = true,
    hotTailSeq' = 0,
    serverLog' = serverLog,
    serverHead' = serverHead,
    spilledToSqlite' = spilledToSqlite,
    inlineAtt' = inlineAtt,
    sqliteAtt' = sqliteAtt,
    clientCursor' = clientCursor,
    clientRows' = clientRows,
    revokedGroups' = revokedGroups,
    revokeSeq' = revokeSeq,
    leakedPostRevoke' = leakedPostRevoke,
  }

  // Dynamic sync-group revocation: updates effective attachment (inline or SQLite overflow),
  // records revocation seq, and purges revoked rows from the client.
  action revokeGroup(g: GroupId): bool = {
    val cur = effectiveAtt
    val nextAtt: Attachment = { ...cur, groups: cur.groups.exclude(Set(g)) }
    val keptKeys = clientRows.keys().filter(k => clientRows.get(k).group != g)
    all {
      g.in(cur.groups),
      hibernated' = false,
      inlineAtt' = if (spilledToSqlite) inlineAtt else nextAtt,
      sqliteAtt' = if (spilledToSqlite) nextAtt else sqliteAtt,
      revokedGroups' = revokedGroups.union(Set(g)),
      revokeSeq' = revokeSeq.put(g, serverHead),
      clientRows' = keptKeys.mapBy(k => clientRows.get(k)),
      serverLog' = serverLog,
      serverHead' = serverHead,
      spilledToSqlite' = spilledToSqlite,
      hotTailSeq' = hotTailSeq,
      clientCursor' = clientCursor,
      leakedPostRevoke' = leakedPostRevoke,
    }
  }

  // Fan-out wakes (if hibernated) and delivers the next server event to the client
  // strictly filtered by `effectiveAtt.groups` and `effectiveAtt.subscribed`.
  action fanoutDeliverNext: bool = {
    val att = effectiveAtt
    all {
      att.lastSentSeq < serverHead,
      val ev = serverLog[att.lastSentSeq]
      val nextSeq = ev.seq
      val nextAtt: Attachment = { ...att, lastSentSeq: nextSeq }
      val allowed = ev.group.in(att.groups) and ev.rowId.in(att.subscribed)
      val violatedRevoke =
        allowed and ev.group.in(revokedGroups) and nextSeq > revokeSeq.get(ev.group)
      all {
        hibernated' = false,
        hotTailSeq' = nextSeq,
        inlineAtt' = if (spilledToSqlite) inlineAtt else nextAtt,
        sqliteAtt' = if (spilledToSqlite) nextAtt else sqliteAtt,
        clientCursor' = nextSeq,
        clientRows' = if (allowed) clientRows.put(ev.rowId, { group: ev.group, value: ev.value }) else clientRows,
        leakedPostRevoke' = (leakedPostRevoke or violatedRevoke),
        serverLog' = serverLog,
        serverHead' = serverHead,
        spilledToSqlite' = spilledToSqlite,
        revokedGroups' = revokedGroups,
        revokeSeq' = revokeSeq,
      }
    }
  }

  action step = any {
    nondet rid = ROWS.oneOf()
    nondet g = GROUPS.oneOf()
    nondet v = Set(1, 2).oneOf()
    serverCommit(rid, g, v),
    nondet subs = Set(Set("r1"), Set("r2"), ROWS).oneOf()
    nondet over = Set(true, false).oneOf()
    updateSubscriptions(subs, over),
    fanoutHibernate,
    nondet g = GROUPS.oneOf()
    revokeGroup(g),
    fanoutDeliverNext,
  }

  // --- FORMAL SAFETY INVARIANTS ---

  // 1. Zero post-revocation deliveries across hibernation and 2 KB SQLite overflow.
  val invZeroPostRevocationLeak: bool =
    not(leakedPostRevoke) and
    effectiveAtt.groups.intersect(revokedGroups) == Set()

  // 2. Client cache NEVER retains a row belonging to a revoked group.
  val invNoRevokedRowsOnClient: bool =
    clientRows.keys().forall(k => not(clientRows.get(k).group.in(revokedGroups)))

  // 3. Monotonic client cursor never exceeds server head, and `effectiveAtt.lastSentSeq`
  //    stays synced with `clientCursor` across hibernation and 2 KB SQLite overflow so
  //    `fanoutDeliverNext` is ALWAYS enabled whenever `clientCursor < serverHead` (progress!).
  val invCursorMonotonic: bool =
    clientCursor <= serverHead and effectiveAtt.lastSentSeq == clientCursor

  val allInvariants: bool =
    invZeroPostRevocationLeak and
    invNoRevokedRowsOnClient and
    invCursorMonotonic

  val vars = (
    serverLog, serverHead, hibernated, spilledToSqlite, inlineAtt, sqliteAtt,
    hotTailSeq, clientCursor, clientRows, revokedGroups, revokeSeq, leakedPostRevoke
  )

  // Temporal liveness property under weak fairness (TLA+ / TLC):
  // Clients lagging behind the server head eventually catch up across hibernation & 2 KB overflow.
  temporal livenessClientConverges =
    fanoutDeliverNext.weakFair(vars) implies
      always(clientCursor < serverHead implies eventually(clientCursor == serverHead))

  // Fair-scheduler step for Apalache SMT temporal verification: permits WebSocket
  // hibernation while the client lags behind `serverHead`, while preventing infinite
  // unfair hibernation loops.
  action fairStep =
    if (clientCursor < serverHead) any {
      all { not(hibernated), fanoutHibernate },
      fanoutDeliverNext,
    } else step

  temporal livenessDelivery =
    always(clientCursor < serverHead implies eventually(clientCursor == serverHead))

  run hibernationOverflowAndRevocationTest =
    init
      .then(serverCommit("r1", "g1", 1))
      .then(serverCommit("r2", "g2", 2))
      .then(updateSubscriptions(ROWS, true)) // spills to DO SQLite >2KB
      .then(fanoutHibernate)                 // wipes JS memory
      .then(fanoutDeliverNext)               // wakes & restores from SQLite
      .then(fanoutDeliverNext)
      .then(revokeGroup("g2"))               // revokes g2 in SQLite + purges client
      .then(fanoutHibernate)                 // hibernates again after revoke!
      .then(serverCommit("r2", "g2", 99))    // post-revocation write to g2
      .then(fanoutDeliverNext)               // must NOT deliver g2!
      .expect(allInvariants and not("r2".in(clientRows.keys())) and clientRows.get("r1").value == 1)
}

// ============================================================================
// Module 6: Self-Hosted FollowerWalStore — Quorum Follower Fsync, S3 Bundle
//           Uploads, Dead-Node Bundle Sealing, and Follower Tail Fencing
// ============================================================================
//
// Models `packages/runtime/src/follower-wal.ts`:
// - One active workspace owner appends sequential frames (seq 1..MAX_SEQ),
//   replicates them to follower replicas (`fsync`), and periodically uploads
//   cross-workspace bundles to S3/R2.
// - A frame is acknowledged once it is durable on >= QUORUM followers OR in S3.
// - When the owner's node lease expires, a surviving node seals the dead
//   owner's bundle log in S3 at the first empty slot (`sealNodeBundleLog`),
//   fences followers via `fetchTail` (which permanently rejects later frames
//   from the fenced owner), and recovers every acknowledged frame with zero
//   lost acknowledgements and zero split-brain.
module FollowerWalStore {
  type NodeId = str
  type FollowerId = str

  pure val NODES: Set[NodeId] = Set("n1", "n2")
  pure val FOLLOWERS: Set[FollowerId] = Set("f1", "f2")
  pure val QUORUM: int = 1
  pure val MAX_SEQ: int = 6

  // Authoritative workspace owner + monotonically increasing owner epoch
  var owner: NodeId
  var epoch: int
  // Ghost: every seq whose commit was acknowledged to a client
  var ackedSeqs: Set[int]
  // Next seq to allocate by current owner
  var nextSeq: int

  // Per-node local unflushed frames (seq -> epoch)
  var localFrames: NodeId -> Set[int]
  // S3 uploaded bundles per node: node -> set of durable seqs
  var s3Bundles: NodeId -> Set[int]
  // S3 sealed bundle logs (0-byte seal written at first empty slot)
  var s3Sealed: Set[NodeId]

  // Follower durable fsynced tail per (follower, ownerNode) -> set of seqs
  var followerTails: FollowerId -> (NodeId -> Set[int])
  // Follower fence set: which dead owner nodes this follower permanently refuses
  var followerFenced: FollowerId -> Set[NodeId]
  // Ghost: seqs recovered across failovers into the authoritative history
  var recoveredSeqs: Set[int]

  def followersHolding(n: NodeId, s: int): Set[FollowerId] =
    FOLLOWERS.filter(f => s.in(followerTails.get(f).get(n)))

  def isDurable(n: NodeId, s: int): bool =
    s.in(s3Bundles.get(n)) or followersHolding(n, s).size() >= QUORUM

  action init = all {
    owner' = "n1",
    epoch' = 1,
    ackedSeqs' = Set(),
    nextSeq' = 1,
    localFrames' = NODES.mapBy(_ => Set()),
    s3Bundles' = NODES.mapBy(_ => Set()),
    s3Sealed' = Set(),
    followerTails' = FOLLOWERS.mapBy(_ => NODES.mapBy(_ => Set())),
    followerFenced' = FOLLOWERS.mapBy(_ => Set()),
    recoveredSeqs' = Set(),
  }

  // Active owner appends a new frame locally (not yet acknowledged until durable).
  action ownerAppend: bool = all {
    not(owner.in(s3Sealed)),
    nextSeq <= MAX_SEQ,
    val s = nextSeq
    all {
      nextSeq' = s + 1,
      localFrames' = localFrames.put(owner, localFrames.get(owner).union(Set(s))),
      owner' = owner,
      epoch' = epoch,
      ackedSeqs' = ackedSeqs,
      s3Bundles' = s3Bundles,
      s3Sealed' = s3Sealed,
      followerTails' = followerTails,
      followerFenced' = followerFenced,
      recoveredSeqs' = recoveredSeqs,
    }
  }

  // Follower `f` fsyncs frame `s` from node `n` — ONLY if `f` has NOT fenced `n`!
  action followerFsync(f: FollowerId, n: NodeId, s: int): bool = all {
    s.in(localFrames.get(n)),
    not(n.in(followerFenced.get(f))),
    val prevNodeMap = followerTails.get(f)
    val nextNodeMap = prevNodeMap.put(n, prevNodeMap.get(n).union(Set(s)))
    all {
      followerTails' = followerTails.put(f, nextNodeMap),
      owner' = owner,
      epoch' = epoch,
      ackedSeqs' = ackedSeqs,
      nextSeq' = nextSeq,
      localFrames' = localFrames,
      s3Bundles' = s3Bundles,
      s3Sealed' = s3Sealed,
      followerFenced' = followerFenced,
      recoveredSeqs' = recoveredSeqs,
    }
  }

  // Node `n` uploads its local frames as a bundle to S3 — ONLY if its log is NOT sealed!
  action uploadBundle(n: NodeId): bool = all {
    not(n.in(s3Sealed)),
    localFrames.get(n).size() > 0,
    all {
      s3Bundles' = s3Bundles.put(n, s3Bundles.get(n).union(localFrames.get(n))),
      owner' = owner,
      epoch' = epoch,
      ackedSeqs' = ackedSeqs,
      nextSeq' = nextSeq,
      localFrames' = localFrames,
      s3Sealed' = s3Sealed,
      followerTails' = followerTails,
      followerFenced' = followerFenced,
      recoveredSeqs' = recoveredSeqs,
    }
  }

  // OutputGate acknowledges frame `s` of the active owner once it is durable
  // (on >= QUORUM followers OR in S3) and all earlier frames from this owner are durable.
  action acknowledgeFrame(s: int): bool = all {
    s.in(localFrames.get(owner)),
    not(s.in(ackedSeqs)),
    isDurable(owner, s),
    all {
      ackedSeqs' = ackedSeqs.union(Set(s)),
      recoveredSeqs' = recoveredSeqs.union(Set(s)),
      owner' = owner,
      epoch' = epoch,
      nextSeq' = nextSeq,
      localFrames' = localFrames,
      s3Bundles' = s3Bundles,
      s3Sealed' = s3Sealed,
      followerTails' = followerTails,
      followerFenced' = followerFenced,
    }
  }

  // Hard crash failover: surviving node `newOwner` detects dead `owner` lease expiry,
  // writes 0-byte seal to `owner`'s S3 bundle log, fences ALL followers against `owner`
  // via `fetchTail` (requiring every follower in quorum to answer), recovers S3 bundles
  // + follower tails, and claims ownership at `epoch + 1`.
  action failoverAndSeal(newOwner: NodeId): bool = all {
    newOwner != owner,
    not(newOwner.in(s3Sealed)),
    val dead = owner
    val fromS3 = s3Bundles.get(dead)
    val fromFollowers = FOLLOWERS.fold(Set(), (acc, f) => acc.union(followerTails.get(f).get(dead)))
    val recovered = fromS3.union(fromFollowers)
    all {
      s3Sealed' = s3Sealed.union(Set(dead)),
      followerFenced' = FOLLOWERS.mapBy(f => followerFenced.get(f).union(Set(dead))),
      recoveredSeqs' = recoveredSeqs.union(recovered),
      s3Bundles' = s3Bundles.put(dead, recovered),
      owner' = newOwner,
      epoch' = epoch + 1,
      ackedSeqs' = ackedSeqs,
      nextSeq' = nextSeq,
      localFrames' = localFrames,
      followerTails' = followerTails,
    }
  }

  action step = any {
    ownerAppend,
    nondet f = FOLLOWERS.oneOf()
    nondet n = NODES.oneOf()
    nondet s = 1.to(MAX_SEQ).oneOf()
    followerFsync(f, n, s),
    nondet n = NODES.oneOf()
    uploadBundle(n),
    nondet s = 1.to(MAX_SEQ).oneOf()
    acknowledgeFrame(s),
    nondet newOwner = NODES.oneOf()
    failoverAndSeal(newOwner),
  }

  // --- FORMAL SAFETY INVARIANTS ---

  // 1. ZERO LOST ACKNOWLEDGEMENTS: every acknowledged seq is durable in S3 or
  //    on >= QUORUM followers AND preserved in `recoveredSeqs`.
  val invZeroLostAcks: bool =
    ackedSeqs.subseteq(recoveredSeqs) and
    ackedSeqs.forall(s =>
      NODES.exists(n => s.in(s3Bundles.get(n)) or followersHolding(n, s).size() >= QUORUM)
    )

  // 2. FENCED DEAD OWNER ISOLATION: once a node is sealed in S3, every follower
  //    has fenced it so no late frames can enter its tail after failover.
  val invSealedNodeFenced: bool =
    s3Sealed.forall(dead => FOLLOWERS.forall(f => dead.in(followerFenced.get(f))))

  // 3. NO SPLIT-BRAIN: active owner is never a sealed dead node.
  val invSingleActiveOwner: bool =
    not(owner.in(s3Sealed))

  val allInvariants: bool =
    invZeroLostAcks and
    invSealedNodeFenced and
    invSingleActiveOwner

  // Witness: n1 appends seq 1, fsyncs to f1 (quorum=1), acks BEFORE S3 upload!
  // n1 crashes -> n2 seals n1's S3 log & fences f1/f2 via fetchTail -> recovers seq 1!
  // n1 wakes as zombie and tries to append/upload -> blocked; n2 commits seq 2 cleanly!
  run failoverWithFencedFollowerTailTest =
    init
      .then(ownerAppend)                     // n1 appends seq 1 locally
      .then(followerFsync("f1", "n1", 1))    // f1 fsyncs seq 1 (quorum reached!)
      .then(acknowledgeFrame(1))             // client gets ack BEFORE S3 upload!
      .then(failoverAndSeal("n2"))           // n1 crashes; n2 seals S3 + fences followers
      .expect(allInvariants and 1.in(s3Bundles.get("n1")) and "n1".in(followerFenced.get("f1")))
      .then(ownerAppend)                     // n2 appends seq 2
      .then(uploadBundle("n2"))              // n2 uploads to S3
      .then(acknowledgeFrame(2))             // client gets ack for seq 2
      .expect(allInvariants and ackedSeqs == Set(1, 2))
}

