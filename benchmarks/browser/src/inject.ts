/**
 * Instrumentation the benchmark installs in the page before the app loads
 * (`Page.addScriptToEvaluateOnNewDocument`). It does not touch the app's code:
 *
 * - PerformanceObserver: `longtask` (main-thread tasks over 50 ms), `long-animation-frame`
 *   (frames over 50 ms), `event` (Event Timing: input to next paint, entries of 16 ms and up).
 * - Paints of `<main>`: a MutationObserver on the app's main panel; after a batch of
 *   mutations, the next frame's paint time (`requestAnimationFrame`, then a message task,
 *   which runs after that frame was produced). `settled(since)` waits until the panel stops
 *   changing and returns the paint of its last change.
 * - Screens: on a frame after <main> changed, before its paint, what the list shows (the view's
 *   title, the search it shows, per status group its count, the rows in the viewport and the
 *   first one, an empty state, the Suspense fallback), and whether a group in the viewport shows
 *   its header with no rows (placeholders only). `screens` keeps each distinct one with its
 *   paint time: the harness times an interaction to the paint of its final screen and checks the
 *   screens in between (flicker, RFC 0004 section 10.4).
 * - Host traffic and React work: message listeners added with `addEventListener` on a
 *   `MessagePort` (the engine host's port) are timed per message (the cache applying the
 *   host's update and the reactions it schedules); `onmessage` handlers of `MessageChannel`
 *   ports are React's scheduler (render and commit of transitions), timed per task.
 */
export const PAGE_INSTRUMENTATION = String.raw`(() => {
  if (window.__sbBench) return;
  const sb = (window.__sbBench = {
    long: [], loaf: [], events: [], host: [], react: [], paints: [], screens: [], lastMutation: 0, lastPaint: 0, mutations: 0,
    clear() { this.long = []; this.loaf = []; this.events = []; this.host = []; this.react = []; this.paints = []; },
  });
  /** What the list shows now (see above): a string, equal for equal screens. */
  sb.screen = () => {
    const main = document.querySelector("main");
    if (!main) return "no main";
    const title = [...main.querySelectorAll("header span")].map((e) => e.textContent.trim()).filter(Boolean).slice(0, 3).join("/");
    const search = main.querySelector("[data-search]")?.getAttribute("data-search") ?? "";
    // The list's scroll viewport: the nearest scrolling ancestor of its groups.
    let scroller = main.querySelector("section")?.parentElement ?? null;
    while (scroller && scroller !== main && !/(auto|scroll)/.test(getComputedStyle(scroller).overflowY)) scroller = scroller.parentElement;
    const view = (scroller ?? main).getBoundingClientRect();
    const top = Math.max(view.top, main.getBoundingClientRect().top), bottom = Math.min(view.bottom, innerHeight);
    const inView = (r) => r.bottom > top && r.top < bottom;
    const groups = [...main.querySelectorAll("section")].map((sec) => {
      const header = sec.querySelector("header");
      const label = header ? header.textContent.trim().replace(/\s+/g, " ") : "?";
      const rows = [...sec.querySelectorAll("[role=button][data-issue-id]")].filter((r) => inView(r.getBoundingClientRect()));
      const ph = [...sec.querySelectorAll("[aria-hidden]")].filter((r) => inView(r.getBoundingClientRect())).length;
      const headerShown = header && inView(header.getBoundingClientRect());
      // A header in view whose rows below it are placeholders only: a header without rows.
      const bare = headerShown && rows.length === 0 && ph > 0 ? " HEADER-WITHOUT-ROWS" : "";
      return label + " [" + rows.length + " " + (rows[0]?.getAttribute("data-issue-id") ?? "-") + (ph ? " +" + ph + "ph" : "") + bare + "]";
    });
    const empty = main.querySelector("[data-empty]") ? " EMPTY" : "";
    const fallback = main.textContent.includes("Loading issues") ? " FALLBACK" : "";
    return title + " q=" + JSON.stringify(search) + empty + fallback + " | " + groups.join(" ");
  };
  let lastScreen = "";
  const observe = (type, fn, opts) => { try { new PerformanceObserver((l) => l.getEntries().forEach(fn)).observe({ type, buffered: true, ...opts }); } catch {} };
  observe("longtask", (e) => sb.long.push({ start: e.startTime, dur: e.duration }));
  observe("long-animation-frame", (e) => sb.loaf.push({ start: e.startTime, dur: e.duration, blocking: e.blockingDuration, render: e.renderStart ? e.startTime + e.duration - e.renderStart : 0 }));
  observe("event", (e) => sb.events.push({ name: e.name, start: e.startTime, dur: e.duration, proc: e.processingEnd - e.processingStart, id: e.interactionId }), { durationThreshold: 16 });

  const harnessPorts = new WeakSet();
  const nextPaint = (cb, shot) => requestAnimationFrame(() => {
    // The frame's content, read before its paint (its style and layout are due now anyway).
    const s = shot ? sb.screen() : null;
    const ch = new MessageChannel();
    harnessPorts.add(ch.port1);
    ch.port1.onmessage = () => {
      const t = performance.now();
      if (s !== null && s !== lastScreen) { lastScreen = s; sb.screens.push({ t, s }); if (sb.screens.length > 2000) sb.screens.splice(0, 1000); }
      cb(t);
    };
    ch.port2.postMessage(0);
  });
  let pending = false;
  const mo = new MutationObserver(() => {
    sb.mutations++;
    sb.lastMutation = performance.now();
    if (pending) return;
    pending = true;
    nextPaint((t) => { pending = false; sb.lastPaint = t; sb.paints.push(t); }, true);
  });
  const attach = () => {
    const main = document.querySelector("main");
    if (main) mo.observe(main, { subtree: true, childList: true, characterData: true, attributes: true });
    else setTimeout(attach, 20);
  };
  attach();
  /**
   * Once <main> has not changed for quietMs (counted from since or its last change): the paint
   * of its last change after since, or null when it did not change after since (or timeout).
   */
  sb.settled = (since, quietMs = 150, timeoutMs = 15000) => new Promise((resolve) => {
    const started = performance.now();
    const tick = () => {
      const now = performance.now();
      if (!pending && now - Math.max(since, sb.lastMutation) >= quietMs) return resolve(sb.lastMutation > since ? sb.lastPaint : null);
      if (now - started > timeoutMs) return resolve(null);
      setTimeout(tick, 10);
    };
    tick();
  });
  /** Screens painted after since ({ t, s }), and the one shown at since. */
  sb.screensSince = (since) => {
    const i = sb.screens.findIndex((x) => x.t > since);
    const after = i < 0 ? [] : sb.screens.slice(i);
    const before = (i < 0 ? sb.screens[sb.screens.length - 1] : sb.screens[i - 1])?.s ?? null;
    return { before, after };
  };
  /** Resolves with the paint after the first change of <main> that makes test() true. */
  sb.paintWhen = (test, timeoutMs = 15000) => new Promise((resolve) => {
    const started = performance.now();
    const check = () => {
      if (test()) return nextPaint(resolve);
      if (performance.now() - started > timeoutMs) return resolve(null);
      requestAnimationFrame(check);
    };
    check();
  });

  // Host messages: listeners added with addEventListener on MessagePorts, timed per message.
  const perEvent = new WeakMap();
  const add = MessagePort.prototype.addEventListener;
  MessagePort.prototype.addEventListener = function (type, listener, opts) {
    if (type !== "message" || typeof listener !== "function") return add.call(this, type, listener, opts);
    const wrapped = function (ev) {
      const t = performance.now();
      try { return listener.call(this, ev); } finally {
        const d = performance.now() - t;
        let rec = perEvent.get(ev);
        if (!rec) { rec = { start: t, dur: 0 }; perEvent.set(ev, rec); sb.host.push(rec); }
        rec.dur += d;
      }
    };
    return add.call(this, type, wrapped, opts);
  };
  // React's scheduler posts its work through a MessageChannel's onmessage.
  const desc = Object.getOwnPropertyDescriptor(MessagePort.prototype, "onmessage");
  Object.defineProperty(MessagePort.prototype, "onmessage", {
    configurable: true,
    get() { return desc.get.call(this); },
    set(fn) {
      if (typeof fn !== "function" || harnessPorts.has(this)) return desc.set.call(this, fn);
      desc.set.call(this, function (ev) {
        const t = performance.now();
        try { return fn.call(this, ev); } finally { sb.react.push({ start: t, dur: performance.now() - t }); }
      });
    },
  });
})();`;
