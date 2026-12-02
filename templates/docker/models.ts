/**
 * Example schema for the `docker-compose.yml` cluster at the repository root.
 *
 * It is mounted into each replica at /app/schema/models.ts and passed to
 * `syncbase serve --schema`. Replace it with your own `@model` classes (a
 * `defineSchema` module or a `syncbase.lock.json` work as well) and restart
 * the replicas. A file under /app/schema resolves `@syncbase/client`.
 */

import { Model, field, model } from "@syncbase/client";

@model({ name: "Item", loadStrategy: "partial", syncGroupTemplates: ["team:{teamId}"] })
export class Item extends Model {
  @field({ indexed: true }) accessor teamId = "";
  @field({ fullText: true }) accessor title = "";
  @field({ indexed: true }) accessor status = "todo";
}
