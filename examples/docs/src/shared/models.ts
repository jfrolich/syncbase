import * as Y from "yjs";
import {
  type CommandDefinition,
  type CrdtFieldController,
  type LwwSetDoc,
  LwwSetCrdtCodec,
  Model,
  type ReactiveCollection,
  belongsTo,
  crdtField,
  createYjsCodec,
  defineCommand,
  field,
  hasMany,
  model,
} from "@syncbase/client";

export const yjsCodec = createYjsCodec(Y);

export type SpaceVisibility = "public" | "team" | "private";
export type PageStatus = "draft" | "published" | "archived";

/**
 * A space is one sync group. Its row carries the group too, so a person outside the space does
 * not even learn its name.
 */
@model({
  name: "Space",
  syncGroups: (s: Space) => (s.syncGroup ? [s.syncGroup] : []),
})
export class Space extends Model {
  @field() accessor name = "";
  @field() accessor slug = "";
  @field() accessor icon = "📚";
  @field() accessor description = "";
  @field({ indexed: true }) accessor syncGroup = "";
  @field<SpaceVisibility>({ enumValues: ["public", "team", "private"], default: () => "team" }) accessor visibility: SpaceVisibility = "team";
  /** Sidebar order: a fractional index (`fractionalKeyBetween`). */
  @field() accessor sortKey = "";
  @hasMany(() => DocPage, { foreignKey: "spaceId", orderBy: "sortKey" }) accessor pages!: ReactiveCollection<DocPage>;
}

/**
 * A page of the wiki. Pages are an `instant` model: every page a person may see is on their
 * device, so the tree, the search palette (`fullText` fields) and offline reading are answered
 * locally with no request. The body is a Yjs document and the tags an LWW set, so concurrent
 * edits to either merge instead of overwriting.
 */
@model({
  name: "DocPage",
  syncGroups: (p: DocPage) => (p.syncGroup ? [p.syncGroup] : []),
})
export class DocPage extends Model {
  @field({ indexed: true }) accessor spaceId = "";
  /** The page this one is nested under; `""` at the top of its space. */
  @field({ indexed: true }) accessor parentId = "";
  @field({ indexed: true }) accessor syncGroup = "";
  @field({ fullText: true }) accessor title = "";
  @field({ fullText: true }) accessor summary = "";
  /**
   * The body as plain text, for search only. The index cannot read a CRDT document, so whoever
   * edits the body writes its text here a moment later.
   */
  @field({ fullText: true }) accessor bodyText = "";
  @field() accessor icon = "📄";
  @field<PageStatus>({ enumValues: ["draft", "published", "archived"], default: () => "draft" }) accessor status: PageStatus = "draft";
  /** How many times the page was published (`publishPage`). */
  @field({ default: () => 0 }) accessor revision = 0;
  @field() accessor publishedBy = "";
  @field({ default: () => 0 }) accessor publishedAt = 0;
  @field() accessor createdBy = "";
  @field() accessor updatedBy = "";
  @field({ default: () => Date.now() }) accessor updatedAt = Date.now();
  /** Order among the pages under the same parent: a fractional index (`fractionalKeyBetween`). */
  @field() accessor sortKey = "";

  @belongsTo(() => Space, { foreignKey: "spaceId", load: "eager" }) accessor space!: Space | undefined;
  @hasMany(() => DocComment, { foreignKey: "pageId", orderBy: "createdAt", pageSize: 50 }) accessor comments!: ReactiveCollection<DocComment>;
  @crdtField(yjsCodec) accessor body!: CrdtFieldController<Y.Doc>;
  @crdtField(LwwSetCrdtCodec) accessor tags!: CrdtFieldController<LwwSetDoc>;
}

/** A comment on a page: loaded per page, never as a whole. */
@model({
  name: "DocComment",
  loadStrategy: "partial",
  syncGroups: (c: DocComment) => (c.syncGroup ? [c.syncGroup] : []),
})
export class DocComment extends Model {
  @field({ indexed: true }) accessor pageId = "";
  @field({ indexed: true }) accessor syncGroup = "";
  @field() accessor authorId = "";
  @field() accessor body = "";
  @field({ default: () => false }) accessor resolved = false;
  @field() accessor resolvedBy = "";
  @field({ default: () => Date.now() }) accessor createdAt = Date.now();
}

type Row = Parameters<CommandDefinition<unknown>["apply"]>[0]["current"];

function scalar(row: Row, name: string): unknown {
  const f = row?.fields[name];
  return f?.kind === "scalar" ? f.value : undefined;
}

/** Who publishes and when come with the command: `apply` reads no clock. */
export interface PublishPayload {
  by: string;
  at: number;
}

const publish: CommandDefinition<PublishPayload>["apply"] = ({ model: modelName, id, current, payload }) => [
  {
    op: "patch",
    model: modelName,
    id,
    fields: {
      status: "published",
      // The next revision depends on the current one, so two people publishing at the same
      // moment produce two revisions, not one.
      revision: Number(scalar(current, "revision") ?? 0) + 1,
      publishedBy: payload.by,
      publishedAt: payload.at,
      updatedBy: payload.by,
      updatedAt: payload.at,
    },
  },
];

/** Publish a page: status, the next revision number, who and when. */
export const publishPage = defineCommand<PublishPayload>({
  name: "publishPage",
  model: "DocPage",
  apply: publish,
  preview: publish,
});

const toggleResolved: CommandDefinition<{ by: string }>["apply"] = ({ model: modelName, id, current, payload }) => {
  const resolved = scalar(current, "resolved") !== true;
  return [{ op: "patch", model: modelName, id, fields: { resolved, resolvedBy: resolved ? payload.by : "" } }];
};

/** Resolve an open comment, or reopen a resolved one. */
export const toggleCommentResolved = defineCommand<{ by: string }>({
  name: "toggleCommentResolved",
  model: "DocComment",
  apply: toggleResolved,
  preview: toggleResolved,
});

export const DOCS_MODELS = [Space, DocPage, DocComment];
export const DOCS_COMMANDS = [publishPage, toggleCommentResolved];
