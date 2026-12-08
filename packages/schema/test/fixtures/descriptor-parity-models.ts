// Every decorator option that reaches the runtime `SchemaDescriptor`. Each field names its
// `type`, so the descriptor the decorators build is the one the lockfile's must equal.
import {
  type CrdtCodec,
  type CrdtFieldController,
  Model,
  type ReactiveCollection,
  belongsTo,
  crdtField,
  createYjsCodec,
  field,
  hasMany,
  model,
  PnCounterCrdtCodec,
} from "@syncbase/client";

/** A stand-in for the `yjs` package, which this package does not depend on. */
class FakeYDoc {
  on(): void {}
  off(): void {}
}
const Y = {
  Doc: FakeYDoc,
  applyUpdate: () => {},
  encodeStateAsUpdate: () => new Uint8Array(0),
  mergeUpdates: (updates: Uint8Array[]) => updates[0] ?? new Uint8Array(0),
};
const yjsCodec = createYjsCodec(Y);

const automergeCodec: CrdtCodec<{ bytes: Uint8Array[] }> = {
  name: "automerge",
  createDoc: () => ({ bytes: [] }),
  applyUpdate: (doc, update) => void doc.bytes.push(update),
  encodeState: (doc) => doc.bytes[0] ?? new Uint8Array(0),
  mergeUpdates: (updates) => updates[0] ?? new Uint8Array(0),
};

@model({ name: "Team", loadStrategy: "instant", allowedSyncGroupPrefixes: ["team:", "org:"] })
export class Team extends Model {
  @field() accessor name = "";
  @hasMany(() => Doc, { foreignKey: "teamId" }) accessor docs!: ReactiveCollection<Doc>;
}

@model({
  name: "Doc",
  loadStrategy: "partial",
  indexes: [{ name: "team_kind", fields: ["teamId", "kind"] }],
  allowedSyncGroupPrefixes: ["team:"],
  syncGroups: (d: Doc) => [`team:${d.teamId}`],
})
export class Doc extends Model {
  // Relations declared before the scalar fields: one whose key is a field declared later, one
  // whose key has no field of its own.
  @belongsTo(() => Team) accessor team: Team | undefined;
  @belongsTo(() => Team, { foreignKey: "ownerTeamId", indexed: false }) accessor ownerTeam: Team | undefined;
  @field({ indexed: true }) accessor teamId = "";
  @field({ indexed: true }) accessor kind = "note";
  @field({ fullText: true }) accessor title = "";
  @field({ lazy: true }) accessor body = "";
  @field({ type: "number", indexed: true }) accessor rank = 0;
  @field({ type: "boolean" }) accessor archived = false;
  @field<string[]>({ type: "json", lazy: true }) accessor labels: string[] = [];
  @field<Uint8Array>({ type: "bytes" }) accessor thumbnail: Uint8Array = new Uint8Array(0);
  @crdtField(yjsCodec) accessor content!: CrdtFieldController<FakeYDoc>;
  @crdtField(yjsCodec, { lazy: false }) accessor summary!: CrdtFieldController<FakeYDoc>;
  @crdtField(PnCounterCrdtCodec) accessor votes!: CrdtFieldController<unknown>;
  @crdtField(automergeCodec) accessor custom!: CrdtFieldController<{ bytes: Uint8Array[] }>;
}

@model({ name: "Draft", loadStrategy: "local" })
export class Draft extends Model {
  @field() accessor text = "";
}

@model({ name: "Profile", loadStrategy: "lazy" })
export class Profile extends Model {
  @field() accessor bio = "";
}

@model({ name: "Archive", loadStrategy: "explicit" })
export class Archive extends Model {
  @field() accessor blob = "";
}

@model({ name: "Stub", loadStrategy: "placeholder" })
export class Stub extends Model {
  @field() accessor label = "";
}

@model()
export class Unnamed extends Model {
  @field() accessor x = "";
}

export const MODELS = [Team, Doc, Draft, Profile, Archive, Stub, Unnamed];
