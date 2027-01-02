/** What the tests need: a server process of their own, a log held open by the probe, and ways to talk to them. */
import { createHmac } from "node:crypto";
import { mkdtempSync, writeFileSync } from "node:fs";
import { rm } from "node:fs/promises";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { decodeWire, encodeWire } from "../../packages/client/src/wire";

export { type Answer, Connection, exact, exactText, type Json, jsonText, Log, type Mutation, mutation, nameOf, parse, probe, rid, Server, signToken, Socket, tempDir, until, withRids, Workspace };

type Json = any;
type Answer = { status: number; body: Buffer };
type Op = { [k: string]: Json };
type Mutation = { clientEventId: string; op: Op };

const binary = (name: string, source: string) => {
  const file = process.env[name];
  if (!file) throw new Error(`${name} is not set: it names the binary to test, made in blood/ with \`blood build ${source} --release -o <file>\``);
  return path.resolve(file);
};
const SERVER = binary("SYNCBASE_SERVER", "server-main"), PROBE = binary("SYNCBASE_SERVER_PROBE", "compare/server-probe");

/** JSON as the server writes it, with bytes as `{"__u8":[...]}`. */
const jsonText = (v: Json): string => JSON.stringify(v, (_, x) => (x instanceof Uint8Array ? { __u8: [...x] } : x));
const parse = (text: string | Uint8Array): Json =>
  JSON.parse(typeof text === "string" ? text : Buffer.from(text).toString(), (_, x) => (Array.isArray(x?.__u8) ? Uint8Array.from(x.__u8) : x));
/** JSON whose integers keep all their digits: a bigint for those that a number cannot hold. */
const exactText = (v: Json): string => JSON.stringify(v, (_, x) => (typeof x === "bigint" ? (JSON as Json).rawJSON(String(x)) : x));
const exact = (text: string): Json =>
  (JSON.parse as Json)(text, (_: string, x: Json, { source }: { source: string }) => (typeof x === "number" && /^-?\d+$/.test(source) && !Number.isSafeInteger(x) ? BigInt(source) : x));

/** A row ID from a short name (up to 16 bytes): the name in hex, so IDs sort as names do. */
function rid(name: string): string {
  const hex = Buffer.from(name).toString("hex");
  if (hex.length > 32) throw new Error(`${name} is too long for a row ID`);
  return hex.padEnd(32, "0").replace(/^(.{8})(.{4})(.{4})(.{4})(.{12})$/, "$1-$2-$3-$4-$5");
}
/** The name a `rid` was made from. */
const nameOf = (id: string) => Buffer.from(id.replaceAll("-", ""), "hex").toString().replaceAll("\0", "");
/** `v`, whose ops name their rows, with the row IDs they stand for. */
function withRids(v: Json): Json {
  if (Array.isArray(v)) return v.map(withRids);
  if (!v || typeof v !== "object" || v instanceof Uint8Array) return v;
  return Object.fromEntries(Object.entries(v).map(([k, x]) => [k, k === "id" && "op" in v && typeof x === "string" ? rid(x) : withRids(x)]));
}

/** A write whose op names its rows. */
const mutation = (clientEventId: string, op: Op): Mutation => ({ clientEventId, op: withRids(op) });

function tempDir(name: string): AsyncDisposable & { path: string } {
  const dir = mkdtempSync(path.join(os.tmpdir(), `sb-server-${name}-`));
  return { path: dir, [Symbol.asyncDispose]: () => rm(dir, { recursive: true, force: true }) };
}

/** What `work` gives, or an error that says what took more than `ms`. */
async function until<T>(what: string, work: Promise<T>, ms = 10_000): Promise<T> {
  let timer: Timer | undefined;
  const late = new Promise<never>((_, fail) => { timer = setTimeout(() => fail(new Error(`no ${what} within ${ms} ms`)), ms); });
  try { return await Promise.race([work, late]); } finally { clearTimeout(timer); }
}

async function* lines(stream: ReadableStream<Uint8Array>): AsyncGenerator<string, undefined> {
  const text = new TextDecoder();
  let rest = "";
  for await (const chunk of stream as unknown as AsyncIterable<Uint8Array>) {
    const parts = (rest + text.decode(chunk, { stream: true })).split("\n");
    rest = parts.pop()!;
    yield* parts;
  }
}

/** One answer of the probe; `null` if it refuses what it got. */
function probe(op: string, arg: string): Json {
  const out = Bun.spawnSync([PROBE, op, os.tmpdir(), arg, "1"]);
  if (out.exitCode !== 0 && out.exitCode !== 1) throw new Error(`the probe ended with ${out.exitCode ?? out.signalCode}: ${out.stderr}`);
  return out.exitCode === 0 ? JSON.parse(out.stdout.toString()) : null;
}

function signToken(claims: Json, secret: string): string {
  const part = (x: Json) => Buffer.from(JSON.stringify(x)).toString("base64url");
  const input = `${part({ alg: "HS256", typ: "JWT" })}.${part(claims)}`;
  return `${input}.${createHmac("sha256", secret).update(input).digest("base64url")}`;
}

/** A kept connection: whole requests, or bytes as they are. */
class Connection implements Disposable {
  private data: Buffer = Buffer.alloc(0);
  private ended = false;
  private wake = () => {};
  private constructor(private readonly socket: net.Socket) {
    socket.on("data", (x: Buffer) => { this.data = Buffer.concat([this.data, x]); this.wake(); });
    socket.on("error", () => {});
    socket.on("close", () => { this.ended = true; this.wake(); });
  }
  static async open(addr: string): Promise<Connection> {
    const at = addr.lastIndexOf(":"), socket = net.connect(Number(addr.slice(at + 1)), addr.slice(0, at));
    await until("connection", new Promise<void>((done, fail) => { socket.once("connect", done); socket.once("error", fail); }));
    return new Connection(socket);
  }
  write(data: string | Uint8Array) { this.socket.write(data); }
  /** The next bytes, as many as `size` says once it can tell from what is there. */
  async take(size: (data: Buffer) => number | undefined, ms = 10_000): Promise<Buffer> {
    const whole = async () => {
      for (;;) {
        const n = size(this.data);
        if (n !== undefined && n <= this.data.length) {
          const out = this.data.subarray(0, n);
          this.data = this.data.subarray(n);
          return out;
        }
        if (this.ended) throw new Error(`connection closed after ${JSON.stringify(this.data.toString())}`);
        await new Promise<void>((done) => { this.wake = done; });
      }
    };
    return until("answer", whole(), ms);
  }
  async head(): Promise<string> {
    const head = await this.take((x) => { const at = x.indexOf("\r\n\r\n"); return at < 0 ? undefined : at + 4; });
    return head.toString();
  }
  /** One HTTP/1.1 request. The bytes of a header are its characters, each below U+0100. */
  async request(method: string, url: string, headers: Record<string, string> = {}, body: string | Uint8Array = ""): Promise<Answer> {
    const data = Buffer.from(body), named = Object.entries(headers).map(([k, v]) => `${k}: ${v}\r\n`).join("");
    this.write(Buffer.concat([Buffer.from(`${method} ${url} HTTP/1.1\r\nhost: x\r\ncontent-length: ${data.length}\r\n${named}\r\n`, "latin1"), data]));
    const head = await this.head(), length = Number(/\r\ncontent-length: *(\d+)/i.exec(head)?.[1] ?? 0);
    return { status: Number(head.slice(9, 12)), body: await this.take(() => length) };
  }
  /** A request with dev-auth headers, whose ops name their rows; its status and the parsed answer. */
  async call(method: string, url: string, user: string, groups: string, body?: Json): Promise<[number, Json]> {
    const headers = { "content-type": "application/json", "x-user": user, "x-groups": groups, "x-workspace": "w" };
    const res = await this.request(method, url, headers, body === undefined ? "" : jsonText(withRids(body)));
    try { return [res.status, parse(res.body)]; } catch { return [res.status, res.body.toString()]; }
  }
  [Symbol.dispose]() { this.socket.destroy(); }
}

type Options = {
  /** More arguments of the server. */
  args?: string[];
  /** With it users need a token; without it they say who they are. */
  secret?: string;
  /** What a shell does before it becomes the server. */
  shell?: string;
};

/** A running server, killed at the end of a test that did not stop it. */
class Server implements AsyncDisposable {
  /** What it wrote to stderr, once it ended. */
  private readonly log: Promise<string>;
  private constructor(private readonly child: Bun.Subprocess<"pipe", "pipe", "pipe">, readonly addr: string, readonly secret: string | undefined) {
    this.log = new Response(child.stderr).text();
  }
  static async start(dir: string, schema: Json, { args = [], secret, shell }: Options = {}): Promise<Server> {
    const file = path.join(dir, "schema.json");
    writeFileSync(file, JSON.stringify(schema));
    const command = [SERVER, "--schema", file, "--data-dir", dir, ...(secret ? ["--jwt-secret", secret] : ["--dev-auth"]), ...args];
    const child = Bun.spawn(shell ? ["sh", "-c", `${shell}; exec "$@"`, "sh", ...command] : command, { stdin: "pipe", stdout: "pipe", stderr: "pipe" });
    const line = (await until("line from the server", lines(child.stdout).next())).value ?? "", addr = /^listening http:\/\/(\S+)$/.exec(line)?.[1];
    const server = new Server(child, addr ?? "", secret);
    if (addr) return server;
    await server[Symbol.asyncDispose]();
    throw new Error(`not listening: ${line}\n${await server.log}`);
  }
  /** Ask it to stop, and wait until it did in order. */
  async close() {
    this.child.kill("SIGTERM");
    await until("end of the server", this.child.exited);
    if (this.child.exitCode !== 0) throw new Error(`the server ended with ${this.child.exitCode ?? this.child.signalCode}: ${await this.log}`);
  }
  async kill() { this.child.kill("SIGKILL"); await this.child.exited; }
  [Symbol.asyncDispose]() { return this.kill(); }
}

/** One workspace of a server, asked in the groups that each call names, as `u` unless it names another user. */
class Workspace implements AsyncDisposable {
  constructor(private readonly server: Server, private readonly id: string) {}
  /** The workspace `w` of a server of its own, whose files are in `ws-w` of `dir`. */
  static async open(dir: string, schema: Json, options: Options = {}): Promise<Workspace> {
    const ws = new Workspace(await Server.start(dir, schema, options), "w");
    // A server opens a workspace when it is first asked for.
    await ws.headSeq();
    return ws;
  }
  private async ask(method: string, url: string, groups: string[], body?: Json, user = "u"): Promise<Json> {
    const { addr, secret } = this.server, token = () => signToken({ sub: user, workspaceId: this.id, syncGroups: groups }, secret!);
    const caller: Record<string, string> = secret ? { authorization: `Bearer ${token()}` } : { "x-user": user, "x-groups": groups.join(",") };
    using conn = await Connection.open(addr);
    const headers = { "x-workspace": this.id, ...caller, connection: "close", "content-type": "application/json" };
    const res = await conn.request(method, url, headers, body === undefined ? "" : jsonText(body));
    if (res.status !== 200) throw new Error(`${url}: ${res.status} ${res.body}`);
    return parse(res.body);
  }
  async commit(groups: string[], mutations: Mutation[], user?: string): Promise<{ events: Json[]; rejected: Json[]; ackedClientEventIds?: string[]; headSeq: number }> {
    return this.ask("POST", "/sync/mutate", groups, { mutations }, user);
  }
  query(spec: Json, groups: string[]) { return this.ask("POST", "/sync/query", groups, { spec }); }
  aggregate(spec: Json, groups: string[]) { return this.ask("POST", "/sync/aggregate", groups, { spec }); }
  /** The events after `lastSeq`; a limit of 0 is none. */
  delta(lastSeq: number, groups: string[], limit = 0, subscriptions: number[] = []) { return this.ask("POST", "/sync/delta", groups, { lastSeq, limit, subscriptions }); }
  async headSeq(): Promise<number> { return (await this.delta(2 ** 52, [])).headSeq; }
  private async command(method: string, name: string): Promise<string> { return (await this.ask(method, `/_admin/${name}`, [])).result; }
  /** Wait until no flush or compaction is due. */
  async settle() { const said = await this.command("POST", "settle"); if (said !== "ok") throw new Error(said); }
  async flush() { const said = await this.command("POST", "flush"); if (said !== "ok") throw new Error(said); }
  describe() { return this.command("GET", "describe"); }
  close() { return this.server.close(); }
  [Symbol.asyncDispose]() { return this.server.kill(); }
}

type Frame = { value: Json; binary: boolean };

/** A WebSocket whose frames wait until they are asked for. The last one is `{ type: "close", code }`. */
class Socket implements Disposable {
  private readonly frames: Frame[] = [];
  private ended = false;
  private wake = () => {};
  private constructor(private readonly ws: WebSocket) {
    ws.binaryType = "arraybuffer";
    ws.onmessage = ({ data }) => this.got(typeof data === "string" ? { value: parse(data), binary: false } : { value: decodeWire(new Uint8Array(data)), binary: true });
    ws.onclose = ({ code }) => { this.ended = true; this.got({ value: { type: "close", code }, binary: false }); };
  }
  private got(frame: Frame) { this.frames.push(frame); this.wake(); }
  /** Fails if the server refuses the handshake. */
  static async open(addr: string, query: string, headers: Record<string, string> = {}): Promise<Socket> {
    const ws = new WebSocket(`ws://${addr}/sync/ws?${query}`, { headers } as never), socket = new Socket(ws);
    await until("handshake", new Promise<void>((done, fail) => {
      ws.addEventListener("open", () => done());
      ws.addEventListener("close", (e) => fail(new Error(`refused: ${e.reason}`)));
    }));
    return socket;
  }
  send(v: Json) { this.ws.send(JSON.stringify(withRids(v))); }
  sendBinary(v: Json) { this.ws.send(encodeWire(withRids(v))); }
  /** The next frame, if one comes within `ms`. */
  async frameWithin(ms: number): Promise<Frame | undefined> {
    if (this.frames.length === 0 && !this.ended) {
      await new Promise<void>((done) => {
        const timer = setTimeout(done, ms);
        this.wake = () => { clearTimeout(timer); done(); };
      });
    }
    return this.frames.shift();
  }
  async frame(): Promise<Frame> {
    const frame = await this.frameWithin(5000);
    if (!frame) throw new Error("no frame came");
    return frame;
  }
  async next(): Promise<Json> { return (await this.frame()).value; }
  /** Every frame until none comes for `ms`. */
  async drain(ms: number): Promise<Json[]> {
    const out: Json[] = [];
    for (let f = await this.frameWithin(ms); f; f = await this.frameWithin(ms)) out.push(f.value);
    return out;
  }
  close() { this.ws.close(); }
  /** Drop the connection without a word. */
  [Symbol.dispose]() { (this.ws as unknown as { terminate(): void }).terminate(); }
}

/** A log of a workspace held open by one probe, which answers a request per line. */
class Log implements AsyncDisposable {
  private readonly child: Bun.Subprocess<"pipe", "pipe", "inherit">;
  private readonly answers: AsyncGenerator<string, undefined>;
  constructor(root: string, fsync = true) {
    this.child = Bun.spawn([PROBE, "log", root, fsync ? "sync" : "", "1"], { stdin: "pipe", stdout: "pipe", stderr: "inherit" });
    this.answers = lines(this.child.stdout);
  }
  private async ask(request: Json): Promise<Json> {
    this.child.stdin.write(`${exactText(request)}\n`);
    this.child.stdin.flush();
    const line = (await until("answer of the log", this.answers.next())).value;
    if (line === undefined) throw new Error("the probe ended");
    const answer = exact(line);
    // The probe does not say which error it was.
    if ("error" in answer) throw new Error("the log failed");
    return answer.ok;
  }
  /** Whom the event `seq` is for, before it is appended. */
  stage(seq: number, groups: Json) { return this.ask({ op: "stage", seq, groups }); }
  append(events: Json[]) { return this.ask({ op: "append", events }); }
  sync() { return this.ask({ op: "sync" }); }
  history(after: number): Promise<{ event: Json; groups?: Json }[]> { return this.ask({ op: "read", seq: after }); }
  async read(after: number): Promise<Json[]> { return (await this.history(after)).map((x) => x.event); }
  async [Symbol.asyncDispose]() { this.child.kill("SIGKILL"); await this.child.exited; }
}
