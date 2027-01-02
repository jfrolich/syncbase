/** What runs around a customer's code, inside its own isolate. The platform hands it `env.__syncbase`, and
 * it turns that into the Durable Object bindings the code expects, and gives those objects alarms, which
 * the runtime doesn't give an object that runs inside one of ours. */
const HOST = String.raw`
import { env, WorkerEntrypoint } from "cloudflare:workers";
const { remote, objects } = env.__syncbase;
delete env.__syncbase;

/** How an object is named between here and the platform: "n:" and its name, or "u:" and a random ID. */
const idOf = key => ({ ...(key.startsWith("n:") && { name: key.slice(2) }), toString: () => key, equals: other => String(other) === key });
const keyOf = id => {
  const key = String(id);
  if (!/^[nu]:/.test(key)) throw new TypeError("Not the ID of an object: " + key);
  return key;
};
const stub = (binding, key) => new Proxy({ id: idOf(key), name: idOf(key).name }, {
  get(own, method) {
    if (method in own) return own[method];
    if (typeof method === "symbol" || method === "then") return undefined;
    if (method === "fetch") return (input, init) => {
      const request = new Request(input, init), headers = new Headers(request.headers);
      headers.set("x-syncbase-object", encodeURIComponent(JSON.stringify([binding, key])));
      return remote.fetch(new Request(request, { headers }));
    };
    return (...args) => remote.call(binding, key, method, args);
  },
});
for (const binding of objects) {
  const get = id => stub(binding, keyOf(id));
  env[binding] = {
    get, idFromString: text => idOf(keyOf(text)), idFromName: name => idOf("n:" + name), getByName: name => get("n:" + name),
    newUniqueId: () => idOf("u:" + crypto.randomUUID().replaceAll("-", "")),
  };
}

/** The alarm of an object is a row in its own database, so it is saved together with what the code writes beside it.
 * The object of the platform around it wakes it. A row that is running is still due when the object restarts halfway. */
export function durable(Class, binding, name) {
  if (typeof Class !== "function") throw new Error("The server doesn't export the class " + name);
  return class extends Class {
    constructor(ctx, env) {
      const { storage } = ctx, key = String(ctx.id), id = idOf(key);
      const row = () => {
        storage.sql.exec("CREATE TABLE IF NOT EXISTS _syncbase_alarm (id INTEGER PRIMARY KEY CHECK (id = 0), at INTEGER NOT NULL, running INTEGER NOT NULL)");
        return storage.sql.exec("SELECT at, running FROM _syncbase_alarm").toArray()[0];
      };
      const save = (at, running) => { row(); storage.sql.exec("INSERT OR REPLACE INTO _syncbase_alarm VALUES (0, ?, ?)", at, running); };
      const clear = () => { row(); storage.sql.exec("DELETE FROM _syncbase_alarm"); };
      let told = Infinity;
      const alarms = {
        async setAlarm(when) {
          const at = Number(when);
          if (!Number.isFinite(at)) throw new TypeError("setAlarm() takes a time in milliseconds or a Date");
          save(at, 0);
          // It looks at the row whenever it wakes, so it only has to hear of an earlier time than it knows. One that
          // doesn't arrive is no loss either: it looks in on every object that is in use.
          if (at < told) { told = at; await remote.wake(binding, key, at).catch(error => { told = Infinity; console.warn("The alarm may be up to a minute late: " + error); }); }
        },
        async getAlarm() { const r = row(); return r && !r.running ? r.at : null; },
        async deleteAlarm() { clear(); },
      };
      const own = target => { for (const [k, value] of Object.entries(alarms)) Object.defineProperty(target, k, { value, configurable: true }); };
      own(storage);
      const transaction = storage.transaction.bind(storage);
      Object.defineProperty(storage, "transaction", { value: run => transaction(txn => { own(txn); return run(txn); }), configurable: true });
      Object.defineProperty(ctx, "id", { value: id, configurable: true });
      super(ctx, env);
      Object.defineProperty(this, "__syncbase_alarm", { value: async tries => {
        told = Infinity;
        const due = row();
        if (!due || due.at > Date.now()) return due?.at ?? null;
        if (typeof this.alarm !== "function") throw new Error(name + " set an alarm but has no alarm()");
        save(due.at, 1);
        await this.alarm({ retryCount: tries, isRetry: tries > 0 });
        const next = row();
        if (next?.running) clear();
        return next && !next.running ? next.at : null;
      } });
    }
    __syncbase_wake(tries) { return this.__syncbase_alarm(tries); }
  };
}

/** Starts the code once before a deployment goes live. That it could be called says that it loads. */
export class SyncbaseCheck extends WorkerEntrypoint { ok() { return true; } }
`;

export const HOST_DIR = "__syncbase/";

/** The modules around the customer's own, of which `main` is the one that starts. */
export function hostModules(main: string, objects: Record<string, string>) {
  const classes = Object.entries(objects).map(([binding, name]) =>
    `export const object_${binding} = durable(app[${JSON.stringify(name)}], ${JSON.stringify(binding)}, ${JSON.stringify(name)});`);
  return {
    [`${HOST_DIR}host.js`]: HOST,
    // The order matters: the bindings are there before the customer's modules run.
    [`${HOST_DIR}main.js`]: [`import { durable } from "./host.js";`, `import * as app from ${JSON.stringify(`../${main}`)};`,
      `export { SyncbaseCheck } from "./host.js";`, `export default app.default ?? {};`, ...classes].join("\n"),
  };
}
