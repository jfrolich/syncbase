// One Worker, two Durable Objects, one R2 bucket. No database.
export class WorkspaceSequencerDO { /* new WorkspaceSequencer({ sql, r2, wasm, … }) */ }
export class WorkspaceFanoutDO   { /* new WorkspaceFanout({ … }) */ }

export default {
  fetch: (req: Request, env: Env) =>
    createSyncbaseWorker<Env>({
      schema: buildSchemaDescriptor([Run, Step]),
      segmentCodec: createWasmSegmentCodec(wasm),
      authenticate: createJwtAuthenticator({ getSecret: (e) => e.JWT_SECRET }),
      getR2: (e) => e.SYNCBASE_R2,
      getSequencer: (e, ws) => sequencerClient(e.SEQUENCER, ws),
      getFanout: (e, ws, shard) => fanoutClient(e.FANOUT, ws, shard),
      upgradeToFanout: (req, e, auth, shard) => forwardSocket(e.FANOUT, req, auth, shard),
    }).fetch(req, env),

  scheduled: (_e: ScheduledEvent, env: Env) => compactAll(env), // L0 → L1 in R2
};
