import * as Y from "yjs";
import { crdtField, createYjsCodec, type CrdtFieldController } from "@syncbase/client";

@model({ name: "Issue", loadStrategy: "partial" })
export class Issue extends Model {
  @field({ fullText: true }) accessor title = "";

  // Shared text: every writer's typing is merged, none is overwritten.
  @crdtField(createYjsCodec(Y)) accessor notes!: CrdtFieldController<Y.Doc>;
}

// Builder streams its findings while Bob edits the same text.
const text = issue.notes.doc.getText("notes");
for await (const token of llm.stream(prompt)) {
  text.insert(text.length, token);
}
