/**
 * A small Chrome DevTools Protocol client for the browser benchmark and captures: starts the
 * installed Chrome (headless by default) with a throwaway profile, opens pages, and talks to
 * them over one WebSocket with flattened sessions. No dependencies beyond Bun.
 */
import { existsSync, mkdtempSync, rmSync } from "node:fs";
import os from "node:os";
import path from "node:path";

const CHROME_CANDIDATES = [
  process.env.CHROME_PATH,
  "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome",
  "/Applications/Chromium.app/Contents/MacOS/Chromium",
  "/usr/bin/google-chrome",
  "/usr/bin/chromium",
].filter(Boolean) as string[];

export function findChrome(): string {
  const found = CHROME_CANDIDATES.find((p) => existsSync(p));
  if (!found) throw new Error("No Chrome found: set CHROME_PATH");
  return found;
}

type Listener = (params: any, sessionId?: string) => void;

export class Cdp {
  private ws!: WebSocket;
  private nextId = 1;
  private readonly waiting = new Map<number, { resolve: (v: any) => void; reject: (e: Error) => void; method: string }>();
  private readonly listeners = new Map<string, Set<Listener>>();

  static async connect(url: string): Promise<Cdp> {
    const c = new Cdp();
    c.ws = new WebSocket(url);
    c.ws.binaryType = "arraybuffer";
    await new Promise<void>((resolve, reject) => {
      c.ws.onopen = () => resolve();
      c.ws.onerror = (e) => reject(new Error(`CDP socket error ${String(e)}`));
    });
    c.ws.onmessage = (ev) => {
      const msg = JSON.parse(typeof ev.data === "string" ? ev.data : new TextDecoder().decode(ev.data as ArrayBuffer));
      if (msg.id !== undefined) {
        const w = c.waiting.get(msg.id);
        if (!w) return;
        c.waiting.delete(msg.id);
        if (msg.error) w.reject(new Error(`${w.method}: ${msg.error.message}`));
        else w.resolve(msg.result);
        return;
      }
      for (const l of c.listeners.get(msg.method) ?? []) l(msg.params, msg.sessionId);
    };
    return c;
  }

  send<T = any>(method: string, params: Record<string, unknown> = {}, sessionId?: string): Promise<T> {
    const id = this.nextId++;
    return new Promise<T>((resolve, reject) => {
      this.waiting.set(id, { resolve, reject, method });
      this.ws.send(JSON.stringify({ id, method, params, ...(sessionId ? { sessionId } : {}) }));
    });
  }

  on(method: string, l: Listener): () => void {
    let set = this.listeners.get(method);
    if (!set) {
      set = new Set();
      this.listeners.set(method, set);
    }
    set.add(l);
    return () => set!.delete(l);
  }

  close(): void {
    this.ws.close();
  }
}

/** One page (a target with its own session). */
export class Page {
  constructor(
    readonly cdp: Cdp,
    readonly sessionId: string,
    readonly targetId: string,
  ) {}

  send<T = any>(method: string, params: Record<string, unknown> = {}): Promise<T> {
    return this.cdp.send<T>(method, params, this.sessionId);
  }

  on(method: string, l: (params: any) => void): () => void {
    return this.cdp.on(method, (p, s) => {
      if (s === this.sessionId) l(p);
    });
  }

  /** Evaluate an expression in the page; returns its value (awaited when it is a Promise). */
  async eval<T = any>(expression: string, timeoutMs = 120_000): Promise<T> {
    // A page whose main thread is stuck never answers: fail instead of waiting forever.
    let timer: ReturnType<typeof setTimeout> | undefined;
    const r = await Promise.race([
      this.send("Runtime.evaluate", { expression, awaitPromise: true, returnByValue: true }),
      new Promise<never>((_, reject) => {
        timer = setTimeout(() => reject(new Error(`page did not answer within ${timeoutMs} ms (main thread busy?)`)), timeoutMs);
      }),
    ]).finally(() => clearTimeout(timer));
    if (r.exceptionDetails) throw new Error(`eval failed: ${r.exceptionDetails.exception?.description ?? r.exceptionDetails.text}`);
    return r.result.value as T;
  }

  /** Poll `expression` until truthy (at most `timeoutMs`). */
  async waitFor<T = any>(expression: string, timeoutMs = 30_000, intervalMs = 25): Promise<T> {
    const end = Date.now() + timeoutMs;
    for (;;) {
      const v = await this.eval<T>(expression).catch(() => undefined);
      if (v) return v;
      if (Date.now() > end) throw new Error(`timed out waiting for ${expression}`);
      await Bun.sleep(intervalMs);
    }
  }

  async goto(url: string): Promise<void> {
    const loaded = new Promise<void>((resolve) => {
      const off = this.on("Page.loadEventFired", () => {
        off();
        resolve();
      });
    });
    await this.send("Page.navigate", { url });
    await loaded;
  }

  async screenshot(file: string, opts: { clip?: { x: number; y: number; width: number; height: number; scale: number } } = {}): Promise<void> {
    const r = await this.send("Page.captureScreenshot", { format: "png", ...(opts.clip ? { clip: opts.clip } : {}) });
    await Bun.write(file, Buffer.from(r.data, "base64"));
  }

  /** Center of the first element matching `selector` (CSS), or null. */
  async center(selector: string): Promise<{ x: number; y: number } | null> {
    return this.eval(
      `(() => { const el = document.querySelector(${JSON.stringify(selector)}); if (!el) return null; const r = el.getBoundingClientRect(); return { x: r.left + r.width / 2, y: r.top + r.height / 2 }; })()`,
    );
  }

  async mouseMove(x: number, y: number): Promise<void> {
    await this.send("Input.dispatchMouseEvent", { type: "mouseMoved", x, y });
  }

  async click(x: number, y: number): Promise<void> {
    await this.send("Input.dispatchMouseEvent", { type: "mouseMoved", x, y });
    await this.send("Input.dispatchMouseEvent", { type: "mousePressed", x, y, button: "left", clickCount: 1 });
    await this.send("Input.dispatchMouseEvent", { type: "mouseReleased", x, y, button: "left", clickCount: 1 });
  }

  async tap(x: number, y: number): Promise<void> {
    await this.send("Input.dispatchTouchEvent", { type: "touchStart", touchPoints: [{ x, y }] });
    await this.send("Input.dispatchTouchEvent", { type: "touchEnd", touchPoints: [] });
  }

  async type(text: string): Promise<void> {
    for (const ch of text) {
      await this.send("Input.dispatchKeyEvent", { type: "keyDown", text: ch, key: ch, unmodifiedText: ch });
      await this.send("Input.dispatchKeyEvent", { type: "keyUp", key: ch });
    }
  }

  async key(key: string, code = key, keyCode = 0): Promise<void> {
    await this.send("Input.dispatchKeyEvent", { type: "rawKeyDown", key, code, windowsVirtualKeyCode: keyCode });
    await this.send("Input.dispatchKeyEvent", { type: "keyUp", key, code, windowsVirtualKeyCode: keyCode });
  }

  async wheel(x: number, y: number, deltaY: number): Promise<void> {
    await this.send("Input.dispatchMouseEvent", { type: "mouseWheel", x, y, deltaX: 0, deltaY });
  }

  async close(): Promise<void> {
    await this.cdp.send("Target.closeTarget", { targetId: this.targetId }).catch(() => {});
  }
}

export interface ChromeOptions {
  headless?: boolean;
  /** Keep the profile (OPFS) between launches: pass the same directory. */
  userDataDir?: string;
  args?: string[];
}

/** A running Chrome; `close()` kills exactly the process it started. */
export class Chrome {
  private constructor(
    readonly proc: ReturnType<typeof Bun.spawn>,
    readonly cdp: Cdp,
    private readonly tmpProfile: string | null,
  ) {}

  static async launch(opts: ChromeOptions = {}): Promise<Chrome> {
    const tmpProfile = opts.userDataDir ? null : mkdtempSync(path.join(os.tmpdir(), "syncbase-chrome-"));
    const userDataDir = opts.userDataDir ?? tmpProfile!;
    const proc = Bun.spawn(
      [
        findChrome(),
        ...(opts.headless === false ? [] : ["--headless=new"]),
        "--remote-debugging-port=0",
        `--user-data-dir=${userDataDir}`,
        "--no-first-run",
        "--no-default-browser-check",
        "--disable-background-networking",
        "--disable-component-update",
        "--disable-renderer-backgrounding",
        "--disable-background-timer-throttling",
        "--disable-backgrounding-occluded-windows",
        "--enable-precise-memory-info",
        "--js-flags=--expose-gc",
        ...(opts.args ?? []),
        "about:blank",
      ],
      { stdout: "ignore", stderr: "pipe" },
    );
    // Chrome prints "DevTools listening on ws://..." on stderr.
    const reader = (proc.stderr as ReadableStream<Uint8Array>).getReader();
    let buf = "";
    const url = await new Promise<string>((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error(`Chrome did not start: ${buf}`)), 30_000);
      void (async () => {
        for (;;) {
          const { value, done } = await reader.read();
          if (done) break;
          buf += new TextDecoder().decode(value);
          const m = /DevTools listening on (ws:\/\/\S+)/.exec(buf);
          if (m) {
            clearTimeout(timer);
            resolve(m[1]!);
            break;
          }
        }
        // Keep draining so Chrome never blocks on a full pipe.
        for (;;) {
          const { done } = await reader.read().catch(() => ({ done: true }));
          if (done) break;
        }
      })();
    });
    const cdp = await Cdp.connect(url);
    return new Chrome(proc, cdp, tmpProfile);
  }

  /** A new page of `width` x `height` (CSS px); `mobile` emulates a phone with touch. */
  async newPage(opts: { width: number; height: number; mobile?: boolean; deviceScaleFactor?: number } = { width: 1440, height: 900 }): Promise<Page> {
    const { targetId } = await this.cdp.send("Target.createTarget", { url: "about:blank" });
    const { sessionId } = await this.cdp.send("Target.attachToTarget", { targetId, flatten: true });
    const page = new Page(this.cdp, sessionId, targetId);
    await page.send("Page.enable");
    await page.send("Runtime.enable");
    await page.send("Emulation.setDeviceMetricsOverride", {
      width: opts.width,
      height: opts.height,
      deviceScaleFactor: opts.deviceScaleFactor ?? 1,
      mobile: opts.mobile ?? false,
    });
    if (opts.mobile) {
      await page.send("Emulation.setTouchEmulationEnabled", { enabled: true, maxTouchPoints: 5 });
      await page.send("Emulation.setEmitTouchEventsForMouse", { enabled: true, configuration: "mobile" });
    }
    return page;
  }

  /** Every target (pages and workers) Chrome has. */
  async targets(): Promise<Array<{ targetId: string; type: string; url: string; title: string }>> {
    const r = await this.cdp.send("Target.getTargets");
    return r.targetInfos;
  }

  /**
   * Start every worker that waits for a debugger. Once a DevTools session attached to a
   * SharedWorker (to throttle it or read its heap), Chrome starts the next instance of that
   * worker paused until a client resumes it, so a benchmark that attached to the first host
   * would otherwise hang on the second load.
   */
  async releaseWorkers(): Promise<void> {
    for (const t of await this.targets()) {
      if (t.type !== "shared_worker" && t.type !== "worker") continue;
      const w = await this.attach(t.targetId).catch(() => null);
      await w?.send("Runtime.runIfWaitingForDebugger").catch(() => {});
    }
  }

  async attach(targetId: string): Promise<Page> {
    const { sessionId } = await this.cdp.send("Target.attachToTarget", { targetId, flatten: true });
    return new Page(this.cdp, sessionId, targetId);
  }

  async close(): Promise<void> {
    try {
      await this.cdp.send("Browser.close");
    } catch {}
    this.cdp.close();
    const exited = await Promise.race([this.proc.exited.then(() => true), Bun.sleep(5000).then(() => false)]);
    if (!exited) this.proc.kill("SIGKILL");
    if (this.tmpProfile) rmSync(this.tmpProfile, { recursive: true, force: true });
  }
}
