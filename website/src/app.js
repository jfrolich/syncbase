(() => {
  const $ = (s, r = document) => r.querySelector(s);
  const $$ = (s, r = document) => Array.from(r.querySelectorAll(s));
  const reduced = matchMedia("(prefers-reduced-motion: reduce)").matches;
  const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

  // ───────────── copy
  const flashCopied = (btn) => {
    btn.setAttribute("data-copied", "");
    setTimeout(() => btn.removeAttribute("data-copied"), 1400);
  };
  const copy = async (text, btn) => {
    try { await navigator.clipboard.writeText(text); } catch { /* clipboard unavailable */ }
    if (btn) flashCopied(btn);
  };
  for (const btn of $$("[data-copy]")) {
    btn.addEventListener("click", () => copy(btn.parentElement.querySelector("[data-copy-src]").textContent.trim(), btn));
  }
  for (const btn of $$("[data-copy-code]")) {
    btn.addEventListener("click", () => {
      const scope = btn.closest(".panel, .codeblock");
      copy($("pre", scope).textContent, btn);
    });
  }
  for (const btn of $$("[data-copy-page]")) {
    btn.addEventListener("click", async () => {
      const url = btn.dataset.copyPage || "/docs.md";
      const md = await fetch(url).then((r) => r.text());
      await copy(md, btn);
      const label = btn.lastChild;
      const prev = label.textContent;
      label.textContent = " Copied";
      setTimeout(() => (label.textContent = prev), 1400);
    });
  }

  // ───────────── tabs
  for (const root of $$("[data-tabs]")) {
    const tabs = $$("[data-tab]", root);
    const panels = $$("[data-panel]", root);
    const select = (i) => {
      tabs.forEach((t) => t.setAttribute("aria-selected", String(t.dataset.tab === String(i))));
      panels.forEach((p) => p.classList.toggle("on", p.dataset.panel === String(i)));
    };
    tabs.forEach((t) => t.addEventListener("click", () => select(t.dataset.tab)));
    root.addEventListener("keydown", (e) => {
      if (e.key !== "ArrowDown" && e.key !== "ArrowUp") return;
      const cur = tabs.findIndex((t) => t.getAttribute("aria-selected") === "true");
      const next = (cur + (e.key === "ArrowDown" ? 1 : tabs.length - 1)) % tabs.length;
      select(next);
      tabs[next].focus();
      e.preventDefault();
    });
  }

  // ───────────── reveal on scroll
  const reveals = $$(".reveal");
  if (reduced || !("IntersectionObserver" in window)) {
    reveals.forEach((el) => el.classList.add("in"));
  } else {
    const io = new IntersectionObserver(
      (entries) => {
        for (const e of entries) {
          if (!e.isIntersecting) continue;
          const siblings = $$(".reveal", e.target.parentElement);
          const idx = Math.max(0, siblings.indexOf(e.target));
          e.target.style.transitionDelay = `${Math.min(idx, 6) * 60}ms`;
          e.target.classList.add("in");
          io.unobserve(e.target);
        }
      },
      { rootMargin: "0px 0px -8% 0px", threshold: 0.12 },
    );
    reveals.forEach((el) => io.observe(el));
  }

  // ───────────── docs scrollspy
  const tocLinks = $$("[data-toc]");
  if (tocLinks.length) {
    const byId = new Map(tocLinks.map((a) => [a.dataset.toc, a]));
    const heads = $$(".prose h2[id], .prose h3[id]");
    let current = null;
    const setActive = (id) => {
      if (id === current) return;
      current = id;
      tocLinks.forEach((a) => a.classList.remove("on"));
      $$(".docs-nav li.open").forEach((li) => li.classList.remove("open"));
      const a = byId.get(id);
      if (!a) return;
      a.classList.add("on");
      let li = a.closest("li");
      while (li) { li.classList.add("open"); li = li.parentElement.closest("li"); }
      const nav = $(".docs-nav");
      const r = a.getBoundingClientRect(), nr = nav.getBoundingClientRect();
      if (r.top < nr.top + 40 || r.bottom > nr.bottom - 40) a.scrollIntoView({ block: "center" });
    };
    const onScroll = () => {
      const y = 120;
      let active = heads[0]?.id;
      for (const h of heads) { if (h.getBoundingClientRect().top - y <= 0) active = h.id; else break; }
      setActive(active);
    };
    addEventListener("scroll", onScroll, { passive: true });
    onScroll();
  }

  // ───────────── architecture: chapter bar scrollspy
  const chapterLinks = $$(".chapter-strip a[href^='#']");
  if (chapterLinks.length) {
    const sections = chapterLinks
      .map((a) => ({ a, el: $(a.getAttribute("href")) }))
      .filter((x) => x.el);
    const onChapterScroll = () => {
      const y = 140;
      let active = sections[0];
      for (const s of sections) {
        if (s.el.getBoundingClientRect().top - y <= 0) active = s;
        else break;
      }
      if (!active || active.a.classList.contains("on")) return;
      chapterLinks.forEach((a) => a.classList.toggle("on", a === active.a));
      // keep the current chapter visible when the strip scrolls sideways (phones)
      const strip = active.a.parentElement;
      strip.scrollTo({ left: active.a.offsetLeft - strip.clientWidth / 2 + active.a.offsetWidth / 2, behavior: reduced ? "auto" : "smooth" });
    };
    addEventListener("scroll", onChapterScroll, { passive: true });
    onChapterScroll();
  }

  // ───────────── hero: live trace
  const trace = $("#trace");
  if (!trace) return;

  const fmt = (n) => n.toLocaleString("en-US");
  const el = {
    seq: $("#t-seq"), rtt: $("#t-rtt"), pend: $("#t-pend"), peers: $("#t-peers"),
    log: $("#log"), doc: $("#doc"),
    title: $("#f-title"), status: $("#f-status"), tokens: $("#f-tokens"),
    bTitle: $("#b-title"), bStatus: $("#b-status"), bTokens: $("#b-tokens"),
  };
  const STATUS = { queued: "queued", doing: "running", review: "in review", done: "done" };

  let seq = 18230;
  let pending = 0;
  let tokens = 12480;
  const doc = { text: "", agent: 0, human: -1, agentAt: 0, humanAt: 0 };
  let relabel = 0;

  const renderDoc = () => {
    const marks = [];
    const now = Date.now();
    const typing = (t) => (now - t < 1100 ? " typing" : "");
    if (doc.agent >= 0) marks.push({ at: doc.agent, html: `<span class="caret${typing(doc.agentAt)}" data-who="agent:builder"></span>` });
    if (doc.human >= 0) marks.push({ at: doc.human, html: `<span class="caret human${typing(doc.humanAt)}" data-who="alice"></span>` });
    clearTimeout(relabel);
    if (typing(doc.agentAt) || typing(doc.humanAt)) relabel = setTimeout(renderDoc, 1150);
    marks.sort((a, b) => a.at - b.at);
    let out = "", last = 0;
    const esc = (s) => s.replace(/&/g, "&amp;").replace(/</g, "&lt;");
    for (const m of marks) { out += esc(doc.text.slice(last, m.at)) + m.html; last = m.at; }
    el.doc.innerHTML = out + esc(doc.text.slice(last));
    const peers = [];
    if (doc.agent >= 0) peers.push(`<span class="peer a${typing(doc.agentAt)}">agent:builder</span>`);
    if (doc.human >= 0) peers.push(`<span class="peer h${typing(doc.humanAt)}">alice</span>`);
    el.peers.innerHTML = peers.join("");
  };

  const flash = (node, byNode, who) => {
    node.classList.remove("flash");
    void node.offsetWidth;
    node.classList.add("flash");
    setTimeout(() => node.classList.remove("flash"), 650);
    if (byNode) {
      byNode.textContent = `← ${who}`;
      byNode.classList.add("on");
      clearTimeout(byNode._t);
      byNode._t = setTimeout(() => byNode.classList.remove("on"), 2600);
    }
  };

  const setStatus = (s) => {
    el.status.innerHTML = `<span class="status-chip" data-s="${s}"><i></i><span>${STATUS[s]}</span></span>`;
  };

  // A write: applies locally now, confirmed after an edge round trip.
  const commit = async (who, op, apply) => {
    apply();
    pending++;
    el.pend.textContent = pending;
    const rtt = 13 + Math.round(Math.random() * 17);
    await sleep(reduced ? 0 : rtt * 9);
    seq++;
    pending--;
    el.pend.textContent = pending;
    el.seq.textContent = `seq ${fmt(seq)}`;
    el.rtt.textContent = `${rtt} ms`;
    const row = document.createElement("div");
    row.className = "log-row";
    const kind = who.startsWith("agent") ? "agent" : "human";
    row.innerHTML = `<span class="seq">${fmt(seq)}</span><span class="who ${kind}">${who}</span><span class="op">${op}</span><span class="ms">${rtt}</span>`;
    el.log.insertBefore(row, el.log.children[1] ?? null);
    while (el.log.children.length > 7) el.log.lastElementChild.remove();
  };

  const typeAgent = async (str, speed = 34) => {
    for (const ch of str) {
      doc.text = doc.text.slice(0, doc.agent) + ch + doc.text.slice(doc.agent);
      if (doc.human >= doc.agent) doc.human++;
      doc.agent++;
      doc.agentAt = Date.now();
      renderDoc();
      await sleep(reduced ? 0 : speed + Math.random() * 30);
    }
  };
  const typeHuman = async (str, speed = 70) => {
    for (const ch of str) {
      doc.text = doc.text.slice(0, doc.human) + ch + doc.text.slice(doc.human);
      if (doc.agent >= doc.human) doc.agent++;
      doc.human++;
      doc.humanAt = Date.now();
      renderDoc();
      await sleep(reduced ? 0 : speed + Math.random() * 60);
    }
  };

  const seedLog = () => {
    const seeds = [
      ["agent:builder", "put <b>Step</b> tool·bun test"],
      ["alice", "patch <b>Run</b> title"],
      ["agent:builder", "cmd <b>recordUsage</b> +920"],
    ];
    for (const [who, op] of seeds) {
      seq++;
      const row = document.createElement("div");
      row.className = "log-row";
      row.style.animation = "none";
      const kind = who.startsWith("agent") ? "agent" : "human";
      row.innerHTML = `<span class="seq">${fmt(seq - 3)}</span><span class="who ${kind}">${who}</span><span class="op">${op}</span><span class="ms">${14 + seq % 9}</span>`;
      el.log.insertBefore(row, el.log.children[1] ?? null);
    }
    seq -= 3;
  };

  const once = async () => {
    // reset
    el.title.textContent = "Fix checkout on Safari";
    setStatus("doing");
    tokens = 12480;
    el.tokens.textContent = fmt(tokens);
    doc.text = ""; doc.agent = 0; doc.human = -1;
    renderDoc();
    await sleep(900);

    // agent streams into the CRDT plan
    const p1 = "Root cause: Safari blocks storage access in the payment iframe.";
    await typeAgent(p1);
    commit("agent:builder", "crdt <b>Run.plan</b> +63B", () => {});
    await sleep(500);

    // alice joins the doc and edits the title while the agent keeps going
    doc.human = doc.text.length;
    renderDoc();
    const agentLine = typeAgent(" Fix: request access before mount, retry once.");
    await sleep(500);
    commit("alice", "patch <b>Run</b> title", () => {
      el.title.textContent = "Fix checkout on Safari 18";
      flash(el.title, el.bTitle, "alice");
    });
    await agentLine;
    commit("agent:builder", "crdt <b>Run.plan</b> +47B", () => {});
    await sleep(600);

    // usage is a command: concurrent increments never clobber
    commit("agent:builder", "cmd <b>recordUsage</b> +1,840", () => {
      tokens += 1840;
      el.tokens.textContent = fmt(tokens);
      flash(el.tokens, el.bTokens, "agent:builder");
    });
    await sleep(700);

    // human types into the same text, mid-stream
    doc.human = p1.length;
    renderDoc();
    await sleep(300);
    const human = typeHuman(" (iOS too)");
    await sleep(200);
    commit("agent:reviewer", "patch <b>Run</b> status", () => {
      setStatus("review");
      flash(el.status, el.bStatus, "agent:reviewer");
    });
    await human;
    commit("alice", "crdt <b>Run.plan</b> +10B", () => {});
    await sleep(1100);

    commit("agent:reviewer", "cmd <b>recordUsage</b> +612", () => {
      tokens += 612;
      el.tokens.textContent = fmt(tokens);
      flash(el.tokens, el.bTokens, "agent:reviewer");
    });
    await sleep(900);
    doc.agent = -1;
    renderDoc();
    commit("agent:reviewer", "patch <b>Run</b> status=done", () => {
      setStatus("done");
      flash(el.status, el.bStatus, "agent:reviewer");
    });
    await sleep(4200);
  };

  seedLog();
  renderDoc();
  if (reduced) { once(); return; }

  let visible = true;
  new IntersectionObserver(([e]) => { visible = e.isIntersecting; }).observe(trace);
  (async () => {
    for (;;) {
      while (!visible || document.hidden) await sleep(400);
      await once();
    }
  })();
})();
