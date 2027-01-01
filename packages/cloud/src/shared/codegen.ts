import type { FieldSchema, ModelSchema, SchemaDescriptor } from "./types.ts";

type FieldWithNullable = FieldSchema & { nullable?: boolean };

function toPascalCase(name: string): string {
  const parts = name.split(/[^A-Za-z0-9]+/).filter(Boolean);
  if (parts.length === 0) return "Model";
  return parts.map((part) => part.charAt(0).toUpperCase() + part.slice(1)).join("");
}

function formatPropertyKey(name: string): string {
  return /^[A-Za-z_$][A-Za-z0-9_$]*$/.test(name) ? name : JSON.stringify(name);
}

function isFieldNullable(field: FieldSchema): boolean {
  const explicit = (field as FieldWithNullable).nullable;
  return explicit !== undefined ? explicit : field.lazy;
}

function fieldTypeToTs(field: FieldSchema): string {
  const nullable = isFieldNullable(field);
  switch (field.fieldType) {
    case "string":
      return nullable ? "string | null" : "string";
    case "number":
      return nullable ? "number | null" : "number";
    case "boolean":
      return nullable ? "boolean | null" : "boolean";
    case "json":
      return "Record<string, unknown> | unknown[] | string | number | boolean | null";
    case "bytes":
      return nullable ? "Uint8Array | null" : "Uint8Array";
    case "crdt":
      return nullable ? "Uint8Array | null" : "Uint8Array";
  }
}

function fieldComment(field: FieldSchema): string | null {
  const notes: string[] = [];
  if (field.indexed) notes.push("indexed");
  if (field.fullText) notes.push("full-text search");
  if (field.crdtCodec) notes.push(`CRDT (${field.crdtCodec})`);
  if (field.lazy) notes.push("lazy");
  return notes.length > 0 ? notes.join(" · ") : null;
}

function sortedModels(schema: SchemaDescriptor): ModelSchema[] {
  return Object.values(schema.models).sort((a, b) => a.name.localeCompare(b.name));
}

/**
 * Generates copy-ready TypeScript row, insert, and database map types for every model in a Syncbase schema.
 */
export function generateTypeScriptTypes(
  schema: SchemaDescriptor,
  projectName: string,
  schemaVersion: number,
): string {
  const models = sortedModels(schema);
  const lines: string[] = [
    "/**",
    ` * Syncbase Cloud generated types for ${projectName}`,
    ` * Schema version: v${schemaVersion}`,
    " *",
    " * Auto-generated from your Syncbase schema. Do not edit by hand.",
    " */",
    "",
  ];

  for (const model of models) {
    const pascal = toPascalCase(model.name);
    lines.push(`export interface ${pascal}Row {`);
    lines.push("  id: string;");
    lines.push("  syncGroups: string[];");
    for (const field of model.fields) {
      const note = fieldComment(field);
      if (note) lines.push(`  /** ${note} */`);
      lines.push(`  ${formatPropertyKey(field.name)}: ${fieldTypeToTs(field)};`);
    }
    lines.push("}");
    lines.push("");

    lines.push(`export type ${pascal}Insert = {`);
    lines.push("  id?: string;");
    lines.push("  syncGroups?: string[];");
    for (const field of model.fields) {
      const optional = isFieldNullable(field) || field.fieldType === "crdt";
      lines.push(`  ${formatPropertyKey(field.name)}${optional ? "?" : ""}: ${fieldTypeToTs(field)};`);
    }
    lines.push("};");
    lines.push("");
  }

  lines.push("export interface DatabaseModels {");
  if (models.length === 0) {
    lines.push("  // No models defined yet. Add models in the Schema Builder to generate row types.");
  } else {
    for (const model of models) {
      const pascal = toPascalCase(model.name);
      lines.push(`  ${formatPropertyKey(model.name)}: ${pascal}Row;`);
    }
  }
  lines.push("}");
  lines.push("");
  lines.push("export type ModelName = keyof DatabaseModels;");
  lines.push("");

  return lines.join("\n");
}

function fieldToJsonSchema(field: FieldSchema): Record<string, unknown> {
  const nullable = isFieldNullable(field);
  const metadata: Record<string, unknown> = {};
  if (field.indexed) metadata["x-syncbase-indexed"] = true;
  if (field.fullText) metadata["x-syncbase-fullText"] = true;
  if (field.lazy) metadata["x-syncbase-lazy"] = true;
  if (field.crdtCodec) metadata["x-syncbase-crdtCodec"] = field.crdtCodec;

  switch (field.fieldType) {
    case "string":
      return { type: nullable ? ["string", "null"] : "string", ...metadata };
    case "number":
      return { type: nullable ? ["number", "null"] : "number", ...metadata };
    case "boolean":
      return { type: nullable ? ["boolean", "null"] : "boolean", ...metadata };
    case "json":
      return {
        type: ["object", "array", "string", "number", "boolean", "null"],
        ...metadata,
      };
    case "bytes":
      return {
        type: nullable ? ["string", "null"] : "string",
        format: "byte",
        description: "Base64-encoded binary field",
        ...metadata,
      };
    case "crdt":
      return {
        type: nullable ? ["string", "null"] : "string",
        format: "byte",
        description: `Base64-encoded CRDT payload (${field.crdtCodec ?? "binary"})`,
        ...metadata,
      };
  }
}

function modelToJsonSchema(model: ModelSchema): Record<string, unknown> {
  const properties: Record<string, unknown> = {
    id: { type: "string", description: "Unique row identifier" },
    syncGroups: {
      type: "array",
      items: { type: "string" },
      description: "Access-control sync groups assigned to this row",
    },
  };
  const required = ["id", "syncGroups"];
  for (const field of model.fields) {
    properties[field.name] = fieldToJsonSchema(field);
    if (!isFieldNullable(field) && field.fieldType !== "crdt") {
      required.push(field.name);
    }
  }
  return {
    type: "object",
    additionalProperties: false,
    required,
    properties,
    "x-syncbase-loadStrategy": model.loadStrategy,
    ...(model.allowedSyncGroupPrefixes.length > 0
      ? { "x-syncbase-allowedSyncGroupPrefixes": model.allowedSyncGroupPrefixes }
      : {}),
  };
}

/**
 * Generates an OpenAPI 3.1.0 specification for a Syncbase Cloud project, including JSON Schemas for every model.
 */
export function generateOpenApiSpec(
  schema: SchemaDescriptor,
  project: { id: string; name: string; schemaVersion: number },
  origin: string,
): Record<string, unknown> {
  const models = sortedModels(schema);
  const modelNames = models.map((m) => m.name);
  const modelSchemas: Record<string, unknown> = {};
  const rowRefs: Array<{ $ref: string }> = [];

  for (const model of models) {
    const schemaKey = `${toPascalCase(model.name)}Row`;
    modelSchemas[schemaKey] = modelToJsonSchema(model);
    rowRefs.push({ $ref: `#/components/schemas/${schemaKey}` });
  }

  const serverUrl = origin.replace(/\/+$/, "");

  const jsonContent = (schemaRef: Record<string, unknown>) => ({
    "application/json": { schema: schemaRef },
  });

  const errorResponses = {
    "400": {
      description: "Invalid request payload or validation error",
      content: jsonContent({ $ref: "#/components/schemas/ErrorResponse" }),
    },
    "401": {
      description: "Missing or invalid authentication credentials",
      content: jsonContent({ $ref: "#/components/schemas/ErrorResponse" }),
    },
    "403": {
      description: "Operation denied by access policies or key scopes",
      content: jsonContent({ $ref: "#/components/schemas/ErrorResponse" }),
    },
  };

  const workspaceParam = {
    name: "workspaceId",
    in: "path",
    required: true,
    schema: { type: "string" },
    description: "Workspace identifier",
  };

  const projectParam = {
    name: "projectId",
    in: "path",
    required: true,
    schema: { type: "string", default: project.id },
    description: "Syncbase Cloud project identifier",
  };

  return {
    openapi: "3.1.0",
    info: {
      title: `${project.name} — Syncbase Cloud API`,
      version: `v${project.schemaVersion}`,
      description:
        "Declarative sync, query, mutation, authentication, and webhook API for Syncbase Cloud.",
    },
    servers: [{ url: serverUrl }],
    security: [{ bearerAuth: [] }],
    tags: [
      { name: "Provisioning", description: "Manage schema, partitions, and access policies" },
      { name: "Auth", description: "End-user authentication and short-lived sync JWT minting" },
      { name: "Data", description: "Declarative queries, mutations, and aggregations" },
      { name: "Webhooks", description: "Database event webhook subscriptions" },
    ],
    components: {
      securitySchemes: {
        bearerAuth: {
          type: "http",
          scheme: "bearer",
          bearerFormat: "JWT",
          description: "Short-lived end-user JWT minted by your backend or Syncbase Auth.",
        },
        secretKey: {
          type: "http",
          scheme: "bearer",
          description: "Project secret API key (sb_sec_...) for server-side provisioning and token minting.",
        },
        publishableKey: {
          type: "apiKey",
          in: "header",
          name: "X-Syncbase-Key",
          description: "Project publishable key (sb_pub_...) for client auth and sync endpoints.",
        },
      },
      schemas: {
        ...modelSchemas,
        ModelName:
          modelNames.length > 0
            ? { type: "string", enum: modelNames }
            : { type: "string", description: "Model identifier" },
        AnyRow:
          rowRefs.length > 0
            ? { oneOf: rowRefs }
            : {
                type: "object",
                properties: {
                  id: { type: "string" },
                  syncGroups: { type: "array", items: { type: "string" } },
                },
              },
        FilterExpr: {
          type: "object",
          description: "Composable Syncbase filter AST (eq, ne, in, range, exists, prefix, text, and, or, not)",
          required: ["type"],
          properties: {
            type: {
              type: "string",
              enum: ["all", "eq", "ne", "in", "notIn", "range", "exists", "prefix", "text", "and", "or", "not"],
            },
            field: { type: "string" },
            value: {},
            values: { type: "array", items: {} },
            query: { type: "string" },
            prefix: { type: ["string", "boolean"] },
            clauses: { type: "array", items: { $ref: "#/components/schemas/FilterExpr" } },
          },
        },
        SortField: {
          type: "object",
          required: ["field"],
          properties: {
            field: { type: "string" },
            direction: { type: "string", enum: ["asc", "desc"], default: "asc" },
            nulls: { type: "string", enum: ["first", "last"], default: "last" },
          },
        },
        QueryRequest: {
          type: "object",
          required: ["model"],
          properties: {
            model: { $ref: "#/components/schemas/ModelName" },
            filter: { $ref: "#/components/schemas/FilterExpr" },
            sort: { type: "array", items: { $ref: "#/components/schemas/SortField" } },
            limit: { type: "integer", minimum: 1, maximum: 100000, default: 50 },
            after: { type: "object", description: "Opaque keyset pagination cursor returned from the previous page" },
            includeTotal: { type: "boolean", default: false },
            select: { type: "array", items: { type: "string" } },
          },
        },
        QueryHit: {
          type: "object",
          required: ["id", "fields"],
          properties: {
            id: { type: "string" },
            score: { type: "number", description: "BM25 relevance score when full-text search is active" },
            fields: { type: "object", additionalProperties: true },
            row: { $ref: "#/components/schemas/AnyRow" },
          },
        },
        QueryResponse: {
          type: "object",
          required: ["hits", "hasNext"],
          properties: {
            hits: { type: "array", items: { $ref: "#/components/schemas/QueryHit" } },
            total: { type: "integer" },
            hasNext: { type: "boolean" },
            nextCursor: { type: "object" },
          },
        },
        AggregateRequest: {
          type: "object",
          required: ["model", "aggregate"],
          properties: {
            model: { $ref: "#/components/schemas/ModelName" },
            filter: { $ref: "#/components/schemas/FilterExpr" },
            aggregate: {
              type: "object",
              required: ["measures"],
              properties: {
                groups: {
                  type: "array",
                  items: {
                    type: "object",
                    required: ["name", "field", "form"],
                    properties: {
                      name: { type: "string" },
                      field: { type: "string" },
                      form: { type: "string", enum: ["value", "expand", "bucket"] },
                      bucket: { type: "string", enum: ["hour", "day", "week", "month"] },
                    },
                  },
                },
                measures: {
                  type: "array",
                  items: {
                    type: "object",
                    required: ["name", "kind"],
                    properties: {
                      name: { type: "string" },
                      kind: { type: "string", enum: ["countAll", "count", "sum", "avg", "min", "max"] },
                      field: { type: ["string", "null"] },
                    },
                  },
                },
                orderBy: { type: "array", items: { $ref: "#/components/schemas/SortField" } },
                limit: { type: "integer", minimum: 1 },
              },
            },
          },
        },
        AggregateResponse: {
          type: "object",
          required: ["groups", "totalGroups", "hasNext"],
          properties: {
            groups: {
              type: "array",
              items: {
                type: "object",
                required: ["columns"],
                properties: {
                  columns: { type: "object", additionalProperties: true },
                },
              },
            },
            totalGroups: { type: "integer" },
            hasNext: { type: "boolean" },
          },
        },
        MutationOp: {
          type: "object",
          required: ["op", "model", "id"],
          properties: {
            op: { type: "string", enum: ["put", "patch", "delete", "crdtUpdate", "crdtCheckpoint"] },
            model: { $ref: "#/components/schemas/ModelName" },
            id: { type: "string" },
            fields: { type: "object", additionalProperties: true },
            syncGroups: { type: "array", items: { type: "string" } },
          },
        },
        MutateRequest: {
          type: "object",
          required: ["mutations"],
          properties: {
            mutations: {
              type: "array",
              items: {
                type: "object",
                required: ["localSeq", "clientEventId", "op"],
                properties: {
                  localSeq: { type: "integer" },
                  clientEventId: { type: "string" },
                  op: { $ref: "#/components/schemas/MutationOp" },
                  ifSeq: { type: "integer", minimum: 0, description: "Refuse the write if the row changed after this seq. 0: if there is a row" },
                },
              },
            },
          },
        },
        MutateResponse: {
          type: "object",
          required: ["events", "rejected"],
          properties: {
            headSeq: { type: "integer" },
            events: { type: "array", items: { type: "object" } },
            rejected: {
              type: "array",
              items: {
                type: "object",
                properties: {
                  clientEventId: { type: "string" },
                  reason: { type: "string" },
                },
              },
            },
          },
        },
        TokenRequest: {
          type: "object",
          required: ["userId", "workspaceId", "roles", "syncGroups"],
          properties: {
            userId: { type: "string" },
            workspaceId: { type: "string" },
            roles: { type: "array", items: { type: "string" } },
            syncGroups: { type: "array", items: { type: "string" } },
            expiresInSeconds: { type: "integer", minimum: 60, maximum: 86400, default: 900 },
          },
        },
        TokenResponse: {
          type: "object",
          required: ["token", "expiresAt"],
          properties: {
            token: { type: "string" },
            expiresAt: { type: "integer", description: "Unix timestamp in milliseconds" },
            refreshToken: { type: "string" },
          },
        },
        AuthCredentials: {
          type: "object",
          required: ["email", "password"],
          properties: {
            email: { type: "string", format: "email" },
            password: { type: "string", format: "password" },
            workspaceId: { type: "string" },
          },
        },
        ProvisionRequest: {
          type: "object",
          properties: {
            schema: { type: "object", description: "Additive Syncbase schema descriptor" },
            partitions: { type: "object", description: "Workspace partitioning strategy" },
            policies: { type: "object", description: "Declarative row-level access policies" },
          },
        },
        Webhook: {
          type: "object",
          required: ["id", "name", "url", "enabled", "models", "events", "workspaces"],
          properties: {
            id: { type: "string" },
            name: { type: "string" },
            url: { type: "string", format: "uri" },
            enabled: { type: "boolean" },
            models: { type: "array", items: { $ref: "#/components/schemas/ModelName" } },
            events: { type: "array", items: { type: "string", enum: ["put", "patch", "delete"] } },
            workspaces: { type: "array", items: { type: "string" } },
            headers: { type: "object", additionalProperties: { type: "string" } },
            source: { type: "string", enum: ["any", "client", "server"] },
            batch: { type: "boolean" },
          },
        },
        ErrorResponse: {
          type: "object",
          required: ["error"],
          properties: {
            error: { type: "string" },
            retryable: { type: "boolean" },
          },
        },
      },
    },
    paths: {
      "/v1/projects/{projectId}/provision": {
        post: {
          tags: ["Provisioning"],
          summary: "Provision project schema, partitions, and access policies",
          security: [{ secretKey: [] }],
          parameters: [projectParam],
          requestBody: {
            required: true,
            content: jsonContent({ $ref: "#/components/schemas/ProvisionRequest" }),
          },
          responses: {
            "200": {
              description: "Provisioning applied",
              content: jsonContent({
                type: "object",
                properties: {
                  schemaVersion: { type: "integer" },
                  schema: { type: "object" },
                  partitions: { type: "object" },
                  policies: { type: "object" },
                },
              }),
            },
            ...errorResponses,
          },
        },
      },
      "/v1/tokens": {
        post: {
          tags: ["Auth"],
          summary: "Mint a short-lived end-user sync JWT",
          security: [{ secretKey: [] }],
          requestBody: {
            required: true,
            content: jsonContent({ $ref: "#/components/schemas/TokenRequest" }),
          },
          responses: {
            "200": {
              description: "Signed user JWT",
              content: jsonContent({ $ref: "#/components/schemas/TokenResponse" }),
            },
            ...errorResponses,
          },
        },
      },
      "/v1/auth/login": {
        post: {
          tags: ["Auth"],
          summary: "Sign in an end-user with email and password",
          security: [{ publishableKey: [] }],
          requestBody: {
            required: true,
            content: jsonContent({ $ref: "#/components/schemas/AuthCredentials" }),
          },
          responses: {
            "200": {
              description: "Authenticated session token",
              content: jsonContent({ $ref: "#/components/schemas/TokenResponse" }),
            },
            ...errorResponses,
          },
        },
      },
      "/v1/auth/signup": {
        post: {
          tags: ["Auth"],
          summary: "Register a new end-user account",
          security: [{ publishableKey: [] }],
          requestBody: {
            required: true,
            content: jsonContent({ $ref: "#/components/schemas/AuthCredentials" }),
          },
          responses: {
            "200": {
              description: "Registered session token",
              content: jsonContent({ $ref: "#/components/schemas/TokenResponse" }),
            },
            ...errorResponses,
          },
        },
      },
      "/p/{workspaceId}/sync/query": {
        post: {
          tags: ["Data"],
          summary: "Query rows with declarative filters, full-text search, and keyset pagination",
          security: [{ bearerAuth: [], publishableKey: [] }, { secretKey: [] }],
          parameters: [workspaceParam],
          requestBody: {
            required: true,
            content: jsonContent({ $ref: "#/components/schemas/QueryRequest" }),
          },
          responses: {
            "200": {
              description: "Matching rows page",
              content: jsonContent({ $ref: "#/components/schemas/QueryResponse" }),
            },
            ...errorResponses,
          },
        },
      },
      "/p/{workspaceId}/sync/mutate": {
        post: {
          tags: ["Data"],
          summary: "Apply put, patch, delete, or CRDT mutations to a workspace",
          security: [{ bearerAuth: [], publishableKey: [] }, { secretKey: [] }],
          parameters: [workspaceParam],
          requestBody: {
            required: true,
            content: jsonContent({ $ref: "#/components/schemas/MutateRequest" }),
          },
          responses: {
            "200": {
              description: "Committed events and any rejected operations",
              content: jsonContent({ $ref: "#/components/schemas/MutateResponse" }),
            },
            ...errorResponses,
          },
        },
      },
      "/p/{workspaceId}/sync/aggregate": {
        post: {
          tags: ["Data"],
          summary: "Aggregate rows with groupBy and count/sum/avg/min/max measures",
          security: [{ bearerAuth: [], publishableKey: [] }, { secretKey: [] }],
          parameters: [workspaceParam],
          requestBody: {
            required: true,
            content: jsonContent({ $ref: "#/components/schemas/AggregateRequest" }),
          },
          responses: {
            "200": {
              description: "Aggregated group rows",
              content: jsonContent({ $ref: "#/components/schemas/AggregateResponse" }),
            },
            ...errorResponses,
          },
        },
      },
      "/p/{workspaceId}/sync/explain": {
        post: {
          tags: ["Data"],
          summary: "Inspect query execution plan, index usage, and optional runtime I/O stats",
          security: [{ bearerAuth: [], publishableKey: [] }, { secretKey: [] }],
          parameters: [workspaceParam],
          requestBody: {
            required: true,
            content: jsonContent({
              allOf: [
                { $ref: "#/components/schemas/QueryRequest" },
                { type: "object", properties: { analyze: { type: "boolean", default: false } } },
              ],
            }),
          },
          responses: {
            "200": {
              description: "Query plan and execution statistics",
              content: jsonContent({ type: "object" }),
            },
            ...errorResponses,
          },
        },
      },
      "/api/projects/{projectId}/webhooks": {
        get: {
          tags: ["Webhooks"],
          summary: "List configured database event webhooks",
          security: [{ secretKey: [] }],
          parameters: [projectParam],
          responses: {
            "200": {
              description: "Configured webhooks",
              content: jsonContent({
                type: "object",
                properties: {
                  webhooks: { type: "array", items: { $ref: "#/components/schemas/Webhook" } },
                },
              }),
            },
            ...errorResponses,
          },
        },
        post: {
          tags: ["Webhooks"],
          summary: "Create a database event webhook",
          security: [{ secretKey: [] }],
          parameters: [projectParam],
          requestBody: {
            required: true,
            content: jsonContent({
              type: "object",
              required: ["name", "url"],
              properties: {
                name: { type: "string" },
                url: { type: "string", format: "uri" },
                enabled: { type: "boolean", default: true },
                models: { type: "array", items: { $ref: "#/components/schemas/ModelName" } },
                events: { type: "array", items: { type: "string", enum: ["put", "patch", "delete"] } },
                workspaces: { type: "array", items: { type: "string" } },
                headers: { type: "object", additionalProperties: { type: "string" } },
                source: { type: "string", enum: ["any", "client", "server"], default: "any" },
                batch: { type: "boolean", default: false },
              },
            }),
          },
          responses: {
            "200": {
              description: "Created webhook",
              content: jsonContent({
                type: "object",
                properties: { webhook: { $ref: "#/components/schemas/Webhook" } },
              }),
            },
            ...errorResponses,
          },
        },
      },
    },
  };
}
