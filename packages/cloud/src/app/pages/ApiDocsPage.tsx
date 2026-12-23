import * as stylex from "@stylexjs/stylex";
import {
  Alert,
  Badge,
  Button,
  Card,
  CardBody,
  CardHeader,
  CodeBlock,
  Collapsible,
  CollapsiblePanel,
  CollapsibleTrigger,
  SegmentedControl,
  Select,
} from "@syncbase/ui";
import { ChevronDown, Download, ExternalLink } from "lucide-react";
import { useMemo, useState } from "react";
import { generateOpenApiSpec, generateTypeScriptTypes } from "../../shared/codegen.ts";
import type { AggregateSpec, FilterExpr, ModelSchema, QuerySpec } from "../../shared/types.ts";
import { api } from "../api.ts";
import type { ConsolePageProps } from "../context.ts";
import { CopyButton } from "../lib/common.tsx";
import { json, modelName, NoModels, options, Page, PageTabs, s, useLoad } from "./part4/common.tsx";
import { EXAMPLE_ID, exampleFields, exampleGroup } from "./part4/examples.ts";

export function ApiDocsPage(props: ConsolePageProps) {
  return <Guide key={props.project.id} {...props} />;
}

function downloadFile(filename: string, contents: string, mimeType: string) {
  const blob = new Blob([contents], { type: mimeType });
  const url = URL.createObjectURL(blob);
  const link = document.createElement("a");
  link.href = url;
  link.download = filename;
  link.click();
  URL.revokeObjectURL(url);
}

function exampleQuery(model: ModelSchema): QuerySpec {
  const fields = exampleFields(model);
  const text = model.fields.find((f) => f.fullText);
  const scalar = model.fields.filter((f) => ["string", "number", "boolean"].includes(f.fieldType));
  const indexed =
    model.indexes[0]?.fields ??
    scalar
      .filter((f) => f.indexed)
      .map((f) => f.name)
      .slice(0, 1);
  const clauses: FilterExpr[] = indexed
    .filter((key) => scalar.some((f) => f.name === key))
    .map((field) => ({ type: "eq", field, value: fields[field] }));
  if (text) clauses.push({ type: "text", field: text.name, query: "example" });
  if (!clauses.length && scalar[0]) clauses.push({ type: "eq", field: scalar[0].name, value: fields[scalar[0].name] });
  return { model: model.name, filter: clauses.length > 1 ? { type: "and", clauses } : clauses[0], limit: 50 };
}

function exampleAggregate(model: ModelSchema): QuerySpec & { aggregate: AggregateSpec } {
  const groupField =
    model.fields.find((f) => f.indexed && (f.fieldType === "string" || f.fieldType === "boolean")) ??
    model.fields.find((f) => f.fieldType === "string" || f.fieldType === "boolean");
  const numField = model.fields.find((f) => f.fieldType === "number");
  return {
    model: model.name,
    aggregate: {
      groups: groupField ? [{ name: groupField.name, field: groupField.name, form: "value" }] : [],
      measures: [
        { name: "total", kind: "countAll" },
        ...(numField ? [{ name: `avg_${numField.name}`, kind: "avg" as const, field: numField.name }] : []),
      ],
      limit: 50,
    },
  };
}

function Guide(props: ConsolePageProps) {
  const [tab, setTab] = useState("Overview & SDK");
  const [lang, setLang] = useState<"ts" | "curl">("ts");
  const keys = useLoad(() => api.keys(props.project.id));
  const guide = useLoad(api.integrationGuide);
  const publishable = keys.data?.keys.find((k) => k.kind === "publishable")?.preview;
  const model = props.schema.models[modelName(props)];
  const origin = location.origin;
  const wsUrl = `${origin.replace(/^http/, "ws")}/p/${publishable ?? "<PUBLISHABLE_KEY>"}/sync/ws`;
  const groups = model ? [exampleGroup(model)] : [];
  const modelCount = Object.keys(props.schema.models).length;

  const tsTypes = useMemo(
    () => generateTypeScriptTypes(props.schema, props.project.name, props.schemaVersion),
    [props.schema, props.project.name, props.schemaVersion],
  );

  const openApiJson = useMemo(
    () =>
      json(
        generateOpenApiSpec(
          props.schema,
          { id: props.project.id, name: props.project.name, schemaVersion: props.schemaVersion },
          origin,
        ),
      ),
    [props.schema, props.project.id, props.project.name, props.schemaVersion, origin],
  );

  const openApiEndpoint = api.openApiUrl(props.project.id);

  const prompt = `Follow ${origin}/integration.md to connect this app to Syncbase project ${props.project.id}${model ? ` using the existing ${model.name} model` : ""}. Keep SYNCBASE_API_KEY on the server and verify client sync with a short-lived user JWT.`;

  const mint = `// Server only. Derive membership from your authenticated session.
const response = await fetch("${origin}/v1/tokens", {
  method: "POST",
  headers: {
    "Content-Type": "application/json",
    Authorization: "Bearer " + process.env.SYNCBASE_API_KEY
  },
  body: JSON.stringify({
    userId: "u1", workspaceId: ${JSON.stringify(props.workspaceId)},
    roles: ["editor"], syncGroups: ${JSON.stringify(groups)}, expiresInSeconds: 900
  })
});
if (!response.ok) throw new Error(await response.text());
const { token, expiresAt } = await response.json();`;

  const setup = `import { WebSocketSyncTransport } from "@syncbase/client";

// Pass the short-lived JWT from your backend and its subject.
export function createTransport(token: string, userId: string) {
  return new WebSocketSyncTransport({
    baseUrl: "${origin}/p/${publishable}",
    schemaVersion: ${props.schemaVersion},
    token, userId
  });
}`;

  function tsRequest(route: string, body: string) {
    return `const response = await fetch("${origin}/sync/${route}", {
  method: "POST",
  headers: {
    "Content-Type": "application/json",
    "X-Syncbase-Key": "${publishable}",
    Authorization: "Bearer " + token
  },
  body: JSON.stringify(${body.replaceAll("\n", "\n  ")})
});
if (!response.ok) throw new Error(await response.text());
const result = await response.json();${route === "mutate" ? "\nif (result.rejected.length) throw new Error(result.rejected[0].reason);" : ""}`;
  }

  function curlRequest(route: string, payload: unknown) {
    return `curl -X POST "${origin}/sync/${route}" \\
  -H "Content-Type: application/json" \\
  -H "X-Syncbase-Key: ${publishable}" \\
  -H "Authorization: Bearer $SYNCBASE_USER_JWT" \\
  -d '${JSON.stringify(payload)}'`;
  }

  const query = model && exampleQuery(model);
  const aggregate = model && exampleAggregate(model);
  const mutatePayload = model && {
    mutations: [
      {
        localSeq: 1,
        clientEventId: "00000000-0000-4000-8000-000000000001",
        op: {
          op: "put",
          model: model.name,
          id: EXAMPLE_ID,
          fields: exampleFields(model),
          syncGroups: groups,
        },
      },
    ],
  };
  const mutationTs =
    model &&
    `{
  mutations: [{
    localSeq: 1,
    clientEventId: crypto.randomUUID(),
    op: ${json({ op: "put", model: model.name, id: EXAMPLE_ID, fields: exampleFields(model), syncGroups: groups }).replaceAll("\n", "\n    ")}
  }]
}`;

  const realtimeTs =
    model &&
    `import { WebSocketSyncTransport } from "@syncbase/client";

const transport = new WebSocketSyncTransport({
  baseUrl: "${origin}/p/${publishable}",
  schemaVersion: ${props.schemaVersion},
  token,
  userId: "u1",
});

// Receive live deltas for ${model.name} in workspace ${JSON.stringify(props.workspaceId)}
transport.onDelta((batch) => {
  const changes = batch.events.filter((e) => e.op.model === ${JSON.stringify(model.name)});
  if (changes.length) console.log("${model.name} updated:", changes);
});`;

  const realtimeCurl =
    model &&
    `# Connect to the live sync stream (e.g. with websocat)
websocat "${wsUrl}?token=$SYNCBASE_USER_JWT"`;

  return (
    <Page
      title="API & Typegen"
      actions={
        model && (
          <Select
            appearance="pill"
            label="Model"
            value={model.name}
            options={options(Object.keys(props.schema.models))}
            onValueChange={props.onSelectModel}
          />
        )
      }
    >
      <PageTabs labels={["Overview & SDK", "TypeScript Types", "OpenAPI Spec"]} value={tab} change={setTab} />

      {tab === "TypeScript Types" ? (
        <Card>
          <CardHeader xstyle={s.wrap}>
            <div {...stylex.props(s.row)}>
              <strong>syncbase.types.ts</strong>
              <Badge mono>
                v{props.schemaVersion} · {modelCount} {modelCount === 1 ? "model" : "models"}
              </Badge>
            </div>
            <div {...stylex.props(s.row)}>
              <CopyButton value={tsTypes} label="Copy types" />
              <Button
                size="sm"
                variant="primary"
                icon={<Download size={13} />}
                onClick={() => downloadFile("syncbase.types.ts", tsTypes, "text/typescript;charset=utf-8")}
              >
                Download .ts
              </Button>
            </div>
          </CardHeader>
          <CardBody xstyle={s.stack}>
            <span {...stylex.props(s.muted)}>
              Generated directly from your active schema. Import row and insert interfaces in your TypeScript client or
              server handlers.
            </span>
            <CodeBlock language="TypeScript" code={tsTypes} lineNumbers maxHeight={560} />
          </CardBody>
        </Card>
      ) : tab === "OpenAPI Spec" ? (
        <Card>
          <CardHeader xstyle={s.wrap}>
            <div {...stylex.props(s.row)}>
              <strong>OpenAPI 3.1.0</strong>
              <Badge mono>{openApiEndpoint}</Badge>
            </div>
            <div {...stylex.props(s.row)}>
              <Button
                size="sm"
                variant="ghost"
                icon={<ExternalLink size={13} />}
                render={<a href={openApiEndpoint} target="_blank" rel="noreferrer" />}
                nativeButton={false}
              >
                Open JSON
              </Button>
              <CopyButton value={openApiJson} label="Copy spec" />
              <Button
                size="sm"
                variant="primary"
                icon={<Download size={13} />}
                onClick={() => downloadFile("openapi.json", openApiJson, "application/json;charset=utf-8")}
              >
                Download openapi.json
              </Button>
            </div>
          </CardHeader>
          <CardBody xstyle={s.stack}>
            <span {...stylex.props(s.muted)}>
              Machine-readable OpenAPI 3.1 specification containing JSON Schemas for all {modelCount} models and project
              data, auth, provisioning, and webhook endpoints.
            </span>
            <CodeBlock language="JSON" code={openApiJson} lineNumbers maxHeight={560} />
          </CardBody>
        </Card>
      ) : (
        <>
          <Card>
            <CardHeader xstyle={s.wrap}>
              Agent Handoff Prompt<Badge mono>{props.project.id}</Badge>
            </CardHeader>
            <CardBody xstyle={s.stack}>
              <CodeBlock code={prompt} language="Prompt" wrap />
              <Collapsible>
                <CollapsibleTrigger render={<Button size="sm" variant="ghost" />}>
                  Full integration guide (/integration.md)
                  <ChevronDown size={13} />
                </CollapsibleTrigger>
                <CollapsiblePanel>
                  {guide.status}
                  {guide.data && <div {...stylex.props(styles.guide)}>{guide.data}</div>}
                </CollapsiblePanel>
              </Collapsible>
            </CardBody>
          </Card>

          {keys.status}
          {keys.data && !publishable && (
            <Alert
              tone="warning"
              title="Create a publishable key to see client examples"
              action={<Button onClick={() => props.onNavigate("settings")}>Settings</Button>}
            />
          )}

          <div {...stylex.props(styles.codeGrid)}>
            {publishable && <CodeBlock language="Client Sync Setup · TypeScript" code={setup} wrap />}
            <CodeBlock language="Server Token Minting · JavaScript" code={mint} wrap />
          </div>

          {!model && <NoModels props={props} />}

          {publishable && model && query && aggregate && mutatePayload && mutationTs && realtimeTs && realtimeCurl && (
            <>
              <div {...stylex.props(s.row, s.spread)}>
                <div {...stylex.props(s.row)}>
                  <strong>Model Snippets</strong>
                  <Badge mono>{model.name}</Badge>
                  <Badge mono>{props.workspaceId}</Badge>
                </div>
                <SegmentedControl
                  value={lang}
                  onValueChange={setLang}
                  options={[
                    { value: "ts", label: "TypeScript SDK" },
                    { value: "curl", label: "cURL" },
                  ]}
                />
              </div>

              <Card>
                <CardHeader xstyle={s.wrap}>
                  Query & Explain<Badge mono>{model.name}</Badge>
                </CardHeader>
                <CardBody xstyle={s.stack}>
                  <span {...stylex.props(s.muted)}>
                    Pass the end-user JWT as the Bearer token. Use explain with analyze to inspect index selection and
                    cost.
                  </span>
                  <div {...stylex.props(s.pair)}>
                    <CodeBlock
                      language={lang === "ts" ? "POST /sync/query · TypeScript" : "POST /sync/query · cURL"}
                      code={lang === "ts" ? tsRequest("query", json(query)) : curlRequest("query", query)}
                    />
                    <CodeBlock
                      language={lang === "ts" ? "POST /sync/explain · TypeScript" : "POST /sync/explain · cURL"}
                      code={
                        lang === "ts"
                          ? tsRequest("explain", json({ ...query, analyze: true }))
                          : curlRequest("explain", { ...query, analyze: true })
                      }
                    />
                  </div>
                </CardBody>
              </Card>

              <div {...stylex.props(s.pair)}>
                <Card>
                  <CardHeader xstyle={s.wrap}>
                    Mutate<Badge mono>{model.name}</Badge>
                  </CardHeader>
                  <CardBody xstyle={s.stack}>
                    <span {...stylex.props(s.muted)}>
                      Use a unique row ID for inserts. Your write policy must permit the operation for the signed-in
                      user.
                    </span>
                    <CodeBlock
                      language={lang === "ts" ? "POST /sync/mutate · TypeScript" : "POST /sync/mutate · cURL"}
                      code={lang === "ts" ? tsRequest("mutate", mutationTs) : curlRequest("mutate", mutatePayload)}
                    />
                  </CardBody>
                </Card>

                <Card>
                  <CardHeader xstyle={s.wrap}>
                    Aggregate<Badge mono>{model.name}</Badge>
                  </CardHeader>
                  <CardBody xstyle={s.stack}>
                    <span {...stylex.props(s.muted)}>
                      Run grouped counts and numeric rollups over indexed fields without fetching every row.
                    </span>
                    <CodeBlock
                      language={lang === "ts" ? "POST /sync/aggregate · TypeScript" : "POST /sync/aggregate · cURL"}
                      code={
                        lang === "ts"
                          ? tsRequest("aggregate", json(aggregate))
                          : curlRequest("aggregate", aggregate)
                      }
                    />
                  </CardBody>
                </Card>
              </div>

              <Card>
                <CardHeader xstyle={s.wrap}>
                  Realtime Subscribe<Badge mono>{model.name}</Badge>
                </CardHeader>
                <CardBody xstyle={s.stack}>
                  <span {...stylex.props(s.muted)}>
                    Stream live row deltas over WebSockets filtered by the user&apos;s workspace and sync groups.
                  </span>
                  <CodeBlock
                    language={lang === "ts" ? "WebSocketSyncTransport · TypeScript" : "WebSocket · CLI"}
                    code={lang === "ts" ? realtimeTs : realtimeCurl}
                  />
                </CardBody>
              </Card>
            </>
          )}
        </>
      )}
    </Page>
  );
}

const styles = stylex.create({
  guide: { whiteSpace: "pre-wrap", maxWidth: "100ch", lineHeight: 1.7, paddingTop: 10 },
  codeGrid: {
    display: "grid",
    gridTemplateColumns: { default: "repeat(2, minmax(0, 1fr))", "@media (max-width: 1360px)": "minmax(0, 1fr)" },
    gap: 14,
  },
});
