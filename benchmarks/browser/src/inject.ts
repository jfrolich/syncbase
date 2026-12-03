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
 * - Host traffic and React work: message listeners added with `addEventListener` on a
 *   `MessagePort` (the engine host's port) are timed per message (the cache applying the
 *   host's update and the reactions it schedules); `onmessage` handlers of `MessageChannel`
 *   ports are React's scheduler (render and commit of transitions), timed per task.
 */
export const PAGE_INSTRUMENTATION = String.raw`(() => {
  if (window.__sbBench) return;
  const sb = (window.__sbBench = {
    long: [], loaf: [], events: [], host: [], react: [], paints: [], lastMutation: 0, lastPaint: 0, mutations: 0,
    clear() { this.long = []; this.loaf = []; this.events = []; this.host = []; this.react = []; this.paints = []; },
  });
  const observe = (type, fn, opts) => { try { new PerformanceObserver((l) => l.getEntries().forEach(fn)).observe({ type, buffered: true, ...opts }); } catch {} };
  observe("longtask", (e) => sb.long.push({ start: e.startTime, dur: e.duration }));
  observe("long-animation-frame", (e) => sb.loaf.push({ start: e.startTime, dur: e.duration, blocking: e.blockingDuration, render: e.renderStart ? e.startTime + e.duration - e.renderStart : 0 }));
  observe("event", (e) => sb.events.push({ name: e.name, start: e.startTime, dur: e.duration, proc: e.processingEnd - e.processingStart, id: e.interactionId }), { durationThreshold: 16 });

  const harnessPorts = new WeakSet();
  const nextPaint = (cb) => requestAnimationFrame(() => {
    const ch = new MessageChannel();
    harnessPorts.add(ch.port1);
    ch.port1.onmessage = () => cb(performance.now());
    ch.port2.postMessage(0);
  });
  let pending = false;
  const mo = new MutationObserver(() => {
    sb.mutations++;
    sb.lastMutation = performance.now();
    if (pending) return;
    pending = true;
    nextPaint((t) => { pending = false; sb.lastPaint = t; sb.paints.push(t); });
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
