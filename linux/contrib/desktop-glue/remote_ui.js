(() => {
  "use strict";
  const TOKEN_KEY = "openrayneo_ui_token", MAX_TURNS = 200;
  const LABELS = { idle: "Idle", listening: "Listening", thinking: "Thinking", tool: "Working", streaming: "Streaming", disconnected: "Disconnected" };
  const STARTERS = ["Summarize git status", "Explain recent changes", "Run the test suite"];
  const el = (id) => document.getElementById(id);
  const dom = Object.fromEntries([
    ["statusPill", "status-pill"], ["statusText", "status-text"], ["cwdBtn", "cwd-btn"], ["cwdText", "cwd-text"],
    ["branchPill", "branch-pill"], ["branchText", "branch-text"], ["quotaBtn", "quota-btn"], ["quotaSummary", "quota-summary"],
    ["quotaPop", "quota-popover"], ["quotaBody", "quota-body"], ["quotaMeta", "quota-meta"], ["quotaRefresh", "quota-refresh-btn"],
    ["copyCidBtn", "copy-cid-btn"], ["resetBtn", "reset-btn"], ["tokenBtn", "token-btn"],
    ["timeline", "timeline"], ["timelineInner", "timeline-inner"], ["notice", "notice"],
    ["form", "composer-form"], ["composerWrap", "composer-wrap"], ["composer", "composer"],
    ["modelSelect", "model-select"], ["modeSelect", "mode-select"], ["permBadge", "perm-badge"], ["permText", "perm-text"],
    ["activityNote", "activity-note"], ["sendBtn", "send-btn"], ["sendLabel", "send-label"],
    ["authDialog", "auth-dialog"], ["authErr", "auth-err"], ["tokenInput", "token-input"], ["authCancel", "auth-cancel"],
  ].map(([k, id]) => [k, el(id)]));

  const app = {
    connected: false, serverId: "", lastRev: -1, state: "disconnected", conversationId: "", cwd: "", cwdDisplay: "",
    repoBranch: "", mode: "accept-edits", modes: ["accept-edits", "plan", "auto"], model: "", models: [],
    permissionMode: "request-review", skipPermissions: false, endpoint: null,
    usage: { available: false, groups: [], fetched_at: null, loading: false, error: "" },
    activeTool: "", subagents: [], busy: false, activeSource: null, activeTargetId: null, activeTurn: null, turns: [],
  };
  const turnEls = new Map();
  let connGen = 0, activeAbort = null, reconnectTimer = null, backoffMs = 500, stickToBottom = true, sending = false, draftGen = 0, refreshingQuota = false, autoCancelId = null, idleWaiters = [];
  const isListeningOnly = () => app.connected && app.busy && app.state === "listening" && !app.activeTurn;
  const notifyIdleWaiters = () => { if (!idleWaiters.length) return; const ws = idleWaiters; idleWaiters = []; for (const fn of ws) fn(); };

  const mk = (tag, cls, text, attrs) => {
    const n = document.createElement(tag);
    if (cls) n.className = cls;
    if (text != null) n.textContent = text;
    if (attrs) for (const [k, v] of Object.entries(attrs)) n.setAttribute(k, v);
    return n;
  };
  const getToken = () => sessionStorage.getItem(TOKEN_KEY) || "";
  const setToken = (tok) => sessionStorage.setItem(TOKEN_KEY, tok);
  const showNotice = (msg) => { dom.notice.textContent = msg || ""; dom.notice.hidden = !msg; };
  const shortCid = (cid) => (cid && cid.length > 12 ? cid.slice(0, 8) : cid);
  const cidLabel = () => (app.conversationId ? "agy -r " + shortCid(app.conversationId) : "agy -r");
  const cloneTurn = (t) => (t && typeof t === "object" ? { ...t, tools: Array.isArray(t.tools) ? t.tools.map((x) => ({ ...x })) : [], metrics: t.metrics && typeof t.metrics === "object" ? { ...t.metrics } : null } : null);
  const clearIdle = () => { app.busy = false; app.activeSource = app.activeTargetId = null; app.activeTool = ""; app.subagents = []; };
  const withStick = (fn) => { const stick = stickToBottom; fn(); if (stick) dom.timeline.scrollTop = dom.timeline.scrollHeight; };
  const syncComposerSize = () => { if (!CSS.supports("field-sizing", "content")) dom.composerWrap.dataset.replicatedValue = dom.composer.value; };
  const openAuthDialog = (msg) => { dom.authErr.textContent = msg || ""; dom.authErr.hidden = !msg; dom.tokenInput.value = ""; if (!dom.authDialog.open) dom.authDialog.showModal(); };
  const pctLevel = (pct, disabled) => (disabled || pct == null ? "disabled" : (pct < 15 ? "low" : (pct < 40 ? "warn" : "ok")));
  const fmtTokens = (n) => (n >= 1000 ? (n / 1000).toFixed(n >= 10000 ? 1 : 2).replace(/\.0$/, "") + "k" : String(n));
  const modelLabel = (id) => (!id ? "Default (agy)" : ((app.models.find((m) => m.id === id) || {}).label || id));

  function fmtReset(iso) {
    const ms = iso ? Date.parse(iso) : NaN;
    if (!Number.isFinite(ms)) return "";
    const d = Math.round((ms - Date.now()) / 1000);
    if (d <= 60) return "Resets soon";
    const mins = Math.floor(d / 60), hrs = Math.floor(mins / 60), days = Math.floor(hrs / 24);
    return days >= 1 ? `Resets in ${days}d ${hrs % 24}h` : (hrs >= 1 ? `Resets in ${hrs}h ${mins % 60}m` : `Resets in ${mins}m`);
  }
  const fmtAge = (ts) => (typeof ts !== "number" || !Number.isFinite(ts) || ts <= 0 ? "never" : ((s) => (s < 5 ? "just now" : (s < 60 ? s + "s ago" : Math.floor(s / 60) + "m ago")))(Math.max(0, Math.round(Date.now() / 1000 - ts))));
  function loadHashToken() {
    if (location.hash.length <= 1) return;
    const params = new URLSearchParams(location.hash.slice(1));
    if (!params.has("token")) return;
    const tok = (params.get("token") || "").trim();
    if (tok) setToken(tok);
    history.replaceState(null, "", location.pathname + location.search);
  }
  async function copyText(text, btn, restoreFn) {
    let ok = false;
    if (navigator.clipboard && navigator.clipboard.writeText) { try { await navigator.clipboard.writeText(text); ok = true; } catch (_) {} }
    if (!ok) {
      const ta = mk("textarea", "visually-hidden", null, { readonly: "" });
      ta.value = text; document.body.appendChild(ta); ta.select(); ta.setSelectionRange(0, text.length);
      try { ok = document.execCommand("copy"); } catch (_) {} ta.remove();
    }
    if (ok && btn) {
      clearTimeout(btn._copyTimer);
      const target = btn.dataset.copyTarget ? el(btn.dataset.copyTarget) : btn;
      if (target) target.textContent = "Copied!";
      btn._copyTimer = setTimeout(restoreFn, 1400);
    }
  }
  function pickPrimaryQuotaGroup() {
    const groups = Array.isArray(app.usage && app.usage.groups) ? app.usage.groups : [];
    if (!groups.length) return null;
    const m = (app.model || "").toLowerCase();
    return groups.find((g) => (m.includes("claude") || m.includes("gpt") ? /claude|gpt/i : /gemini/i).test(g.name || "")) || groups[0];
  }

  function renderQuota() {
    const u = app.usage || {}, groups = Array.isArray(u.groups) ? u.groups : [];
    const primary = pickPrimaryQuotaGroup();
    if (primary) {
      const b5 = primary.buckets.find((b) => b.window === "5h"), bw = primary.buckets.find((b) => b.window === "weekly");
      const parts = [], activePcts = [];
      for (const [pfx, b] of [["5h", b5], ["Wk", bw]]) if (b) {
        parts.push(pfx + " " + (b.disabled || b.remaining_pct == null ? "—" : b.remaining_pct + "%"));
        if (!b.disabled && b.remaining_pct != null) activePcts.push(b.remaining_pct);
      }
      dom.quotaSummary.textContent = parts.length ? parts.join(" · ") : "Quota";
      dom.quotaBtn.dataset.level = activePcts.length ? pctLevel(Math.min(...activePcts), false) : "muted";
    } else { dom.quotaSummary.textContent = (u.loading || refreshingQuota) ? "Quota…" : "Quota"; dom.quotaBtn.dataset.level = "muted"; }
    dom.quotaRefresh.disabled = !app.connected || refreshingQuota;
    dom.quotaRefresh.textContent = refreshingQuota ? "Refreshing…" : "Refresh";
    const bodyFrag = document.createDocumentFragment();
    if (groups.length) {
      for (const grp of groups) {
        const gEl = mk("section", "quota-group"); gEl.appendChild(mk("div", "quota-group-name", grp.name || grp.short || "Quota"));
        for (const b of grp.buckets || []) {
          const row = mk("div", "quota-row"), top = mk("div", "quota-row-top");
          top.append(mk("span", "", b.name || b.label || "Limit"), mk("span", "quota-pct", b.disabled ? "Disabled" : (b.remaining_pct == null ? "—" : b.remaining_pct + "%")));
          const track = mk("div", "quota-track", null, { role: "progressbar", "aria-valuemin": "0", "aria-valuemax": "100", "aria-valuenow": String(b.remaining_pct ?? 0), "aria-label": (grp.short || "") + " " + (b.label || "") });
          const fill = mk("div", "quota-fill", null, { "data-level": pctLevel(b.remaining_pct, b.disabled) });
          fill.style.setProperty("--pct", (b.disabled || b.remaining_pct == null ? 0 : b.remaining_pct) + "%");
          track.appendChild(fill); row.append(top, track);
          if (!b.disabled && b.reset_time) { const rst = fmtReset(b.reset_time); if (rst) row.appendChild(mk("div", "quota-reset", rst, { title: new Date(b.reset_time).toLocaleString() })); }
          gEl.appendChild(row);
        }
        bodyFrag.appendChild(gEl);
      }
    } else bodyFrag.appendChild(mk("p", "quota-empty", u.error ? "Quota unavailable: " + u.error : (u.loading ? "Loading account quota…" : "Click Refresh to query agy usage.")));
    dom.quotaBody.replaceChildren(bodyFrag);

    const metaFrag = document.createDocumentFragment(), ep = app.endpoint, epLabel = ep && ep.label ? ep.label : "";
    for (const [k, v, title] of [
      ["Folder", app.cwdDisplay || app.cwd || "—", app.cwd || ""],
      ["Model", modelLabel(app.model), app.model || "default"],
      ["Permission", app.skipPermissions ? "always-proceed (skip-perms)" : (app.permissionMode || "request-review"), ""],
      ...(epLabel ? [["Voice VAD", epLabel, (ep && ep.reason) || epLabel]] : []),
      ["Session", app.conversationId ? shortCid(app.conversationId) : "none", app.conversationId || ""],
      ["Updated", fmtAge(u.fetched_at), ""],
    ]) metaFrag.append(mk("dt", "", k), mk("dd", "", v, title ? { title } : null));
    dom.quotaMeta.replaceChildren(metaFrag);
  }

  function renderHeader() {
    const st = app.connected ? (app.state || "idle") : "disconnected";
    dom.statusPill.dataset.state = st; dom.statusText.textContent = LABELS[st] || st;
    const folderLabel = app.cwdDisplay || app.cwd || "—";
    if (!dom.cwdBtn._copyTimer) dom.cwdText.textContent = folderLabel;
    dom.cwdBtn.title = app.cwd ? "Copy path: " + app.cwd : "Workspace folder"; dom.cwdBtn.dataset.copyTarget = "cwd-text";
    const branchOnly = app.repoBranch && app.repoBranch.includes("@") ? app.repoBranch.split("@").slice(1).join("@") : app.repoBranch;
    dom.branchText.textContent = branchOnly || ""; dom.branchPill.hidden = !branchOnly;
    if (app.repoBranch) dom.branchPill.title = app.repoBranch;
    const notes = [...(app.activeTool ? [app.activeTool] : []), ...(app.subagents.length ? ["subagent: " + app.subagents.join(", ")] : [])];
    dom.activityNote.textContent = notes.join(" · "); dom.activityNote.hidden = !notes.length;
    const modelOpts = [{ id: "", label: "Default (agy)" }, ...app.models];
    if (app.model && !modelOpts.some((m) => m.id === app.model)) modelOpts.push({ id: app.model, label: app.model });
    const modelSig = modelOpts.map((m) => m.id + "\t" + m.label).join("\n");
    if (dom.modelSelect.dataset.sig !== modelSig) {
      const f = document.createDocumentFragment(); for (const m of modelOpts) f.appendChild(mk("option", "", m.label, { value: m.id }));
      dom.modelSelect.replaceChildren(f); dom.modelSelect.dataset.sig = modelSig;
    }
    dom.modelSelect.value = app.model || ""; dom.modelSelect.disabled = !app.connected || app.busy;
    const modes = app.modes.length ? app.modes : ["accept-edits", "plan", "auto"];
    if (Array.from(dom.modeSelect.options, (o) => o.value).join("\0") !== modes.join("\0")) {
      const f = document.createDocumentFragment(); for (const m of modes) f.appendChild(mk("option", "", m, { value: m }));
      dom.modeSelect.replaceChildren(f);
    }
    if (modes.includes(app.mode)) dom.modeSelect.value = app.mode;
    dom.modeSelect.disabled = dom.resetBtn.disabled = !app.connected || app.busy;
    const isAutoPerm = app.skipPermissions || app.permissionMode === "always-proceed";
    dom.permBadge.dataset.perm = isAutoPerm ? "auto" : "review"; dom.permText.textContent = isAutoPerm ? "Auto-approve" : "Review";
    dom.permBadge.title = isAutoPerm ? "Permission mode: always-proceed (--dangerously-skip-permissions)" : "Permission mode: " + (app.permissionMode || "request-review") + " — headless shell commands require --dangerously-skip-permissions or settings.json allow-rules";
    dom.copyCidBtn.disabled = !app.conversationId;
    if (!dom.copyCidBtn._copyTimer) dom.copyCidBtn.textContent = cidLabel();
    dom.copyCidBtn.title = app.conversationId ? "Copy: agy -r " + app.conversationId : "No active conversation";
    const stopMode = app.busy && !(isListeningOnly() && (dom.composer.value.trim() || sending));
    dom.sendBtn.type = stopMode ? "button" : "submit"; dom.sendBtn.dataset.kind = stopMode ? "stop" : "send";
    dom.sendLabel.textContent = stopMode ? "Stop" : "Send"; dom.sendBtn.setAttribute("aria-label", stopMode ? "Stop current turn" : "Send message");
    dom.sendBtn.disabled = !app.connected || (stopMode ? !app.activeTargetId : sending);
    renderQuota();
  }

  function appendInline(parent, text) {
    const re = /`([^`]+)`|\*\*([^\s*](?:[\s\S]*?[^\s*])?)\*\*|\*([^\s*](?:[^*\n]*?[^\s*])?)\*|(?<![A-Za-z0-9_])_([^\s_](?:[^_\n]*?[^\s_])?)_(?![A-Za-z0-9_])/g;
    let last = 0, m;
    while ((m = re.exec(text)) !== null) {
      if (m.index > last) parent.appendChild(document.createTextNode(text.slice(last, m.index)));
      if (m[1] !== undefined) parent.appendChild(mk("code", "", m[1]));
      else { const tag = mk(m[2] !== undefined ? "strong" : "em"); appendInline(tag, m[2] ?? m[3] ?? m[4]); parent.appendChild(tag); }
      last = re.lastIndex;
    }
    if (last < text.length) parent.appendChild(document.createTextNode(text.slice(last)));
  }

  function splitRow(l) {
    const s = l.trim().replace(/^\|/, "").replace(/(?<!\\)\|$/, ""), out = [];
    let cur = "";
    for (let i = 0; i < s.length; i++) {
      if (s[i] === "\\" && s[i + 1] === "|") { cur += "|"; i++; }
      else if (s[i] === "|") { out.push(cur.trim()); cur = ""; }
      else cur += s[i];
    }
    out.push(cur.trim()); return out;
  }
  const isTableSep = (l) => l.includes("|") && splitRow(l).every((c) => /^:?-{1,}:?$/.test(c));

  function buildCodeBlock(lang, codeText) {
    const wrap = mk("div", "code-block"), head = mk("div", "code-head"), pre = mk("pre", "scroller", null, { role: "region", tabindex: "0", "aria-label": (lang || "code") + " block" });
    const btn = mk("button", "mini-btn", "Copy", { type: "button" });
    btn.addEventListener("click", () => copyText(codeText, btn, () => { btn._copyTimer = null; btn.textContent = "Copy"; }));
    head.append(mk("span", "", lang || "code"), btn); pre.appendChild(mk("code", "", codeText)); wrap.append(head, pre); return wrap;
  }
  function buildTable(headers, rows) {
    const wrap = mk("div", "table-wrap scroller", null, { role: "region", tabindex: "0", "aria-label": "Table" });
    const table = mk("table"), thead = mk("thead"), htr = mk("tr"), tbody = mk("tbody");
    for (const h of headers) { const th = mk("th", "", null, { scope: "col" }); appendInline(th, h); htr.appendChild(th); }
    thead.appendChild(htr);
    for (const row of rows) {
      const tr = mk("tr");
      for (let c = 0; c < headers.length; c++) { const td = mk("td"); td.dataset.label = headers[c]; appendInline(td, row[c] || ""); tr.appendChild(td); }
      tbody.appendChild(tr);
    }
    table.append(thead, tbody); wrap.appendChild(table); return wrap;
  }

  function renderMarkdown(src) {
    const frag = document.createDocumentFragment(), lines = String(src || "").replace(/\r\n/g, "\n").split("\n");
    for (let i = 0; i < lines.length;) {
      const line = lines[i]; if (!line.trim()) { i++; continue; }
      const fence = /^(`{3,})\s*([^\s`]*)[^`]*$/.exec(line);
      if (fence) {
        const closeRe = new RegExp("^`{" + fence[1].length + ",}\\s*$"), body = [];
        for (i++; i < lines.length && !closeRe.test(lines[i]); i++) body.push(lines[i]);
        if (i < lines.length) i++;
        frag.appendChild(buildCodeBlock(fence[2] || "", body.join("\n"))); continue;
      }
      const h = /^(#{1,6})\s+(.+?)\s*#*$/.exec(line);
      if (h) { const elH = mk("h" + h[1].length); appendInline(elH, h[2]); frag.appendChild(elH); i++; continue; }
      if (line.includes("|") && i + 1 < lines.length && isTableSep(lines[i + 1])) {
        const headers = splitRow(line), rows = [];
        for (i += 2; i < lines.length && lines[i].trim() && lines[i].includes("|") && !/^```/.test(lines[i]); i++) rows.push(splitRow(lines[i]));
        frag.appendChild(buildTable(headers, rows)); continue;
      }
      if (/^>\s?/.test(line)) {
        const q = []; for (; i < lines.length && /^>\s?/.test(lines[i]); i++) q.push(lines[i].replace(/^>\s?/, ""));
        const bq = mk("blockquote"); bq.appendChild(renderMarkdown(q.join("\n"))); frag.appendChild(bq); continue;
      }
      const listRe = /^\s*[-*]\s+/.test(line) ? /^\s*[-*]\s+/ : (/^\s*\d+\.\s+/.test(line) ? /^\s*\d+\.\s+/ : null);
      if (listRe) {
        const listEl = mk(listRe.source.includes("\\d") ? "ol" : "ul");
        for (; i < lines.length && listRe.test(lines[i]); i++) { const li = mk("li"); appendInline(li, lines[i].replace(listRe, "")); listEl.appendChild(li); }
        frag.appendChild(listEl); continue;
      }
      const p = mk("p");
      for (let first = true; i < lines.length && (first || (lines[i].trim() && !/^`{3,}|^#{1,6}\s+|^>\s?|^\s*[-*]\s+|^\s*\d+\.\s+/.test(lines[i]) && !(lines[i].includes("|") && i + 1 < lines.length && isTableSep(lines[i + 1])))); i++, first = false) {
        if (!first) p.appendChild(mk("br")); appendInline(p, lines[i]);
      }
      frag.appendChild(p);
    }
    return frag;
  }

  function renderToolSummary(list) {
    const running = list.filter((t) => t.state === "running"), errored = list.filter((t) => t.state === "error");
    if (running.length) {
      const active = running[running.length - 1];
      return (list.length > 1 ? list.length + " steps · " : "") + "Running " + (active.label || active.tool_name || "tool");
    }
    const n = list.length + (list.length === 1 ? " step" : " steps");
    return errored.length ? n + " (" + errored.length + " failed)" : "Completed " + n;
  }

  function renderBanner(banner, turn) {
    const isErr = turn.status === "error", isCancel = turn.status === "cancelled", frag = document.createDocumentFragment();
    banner.hidden = !isErr && !isCancel; banner.dataset.kind = isErr ? "error" : "cancelled";
    if (!isErr && !isCancel) { banner.replaceChildren(frag); return; }
    frag.appendChild(mk("div", "", isErr ? (turn.error ? "Error: " + turn.error : "Turn failed.") : (turn.error || "Turn cancelled.")));
    if (isErr && /denied action/i.test(turn.error || "")) {
      frag.appendChild(mk("div", "banner-hint", "Headless stream-json cannot prompt interactively. Start with --dangerously-skip-permissions (or OPENRAYNEO_AGY_SKIP_PERMISSIONS=1), allow the tool in settings.json, or resume in a terminal."));
      const acts = mk("div", "banner-actions");
      if (app.mode !== "auto") {
        const autoBtn = mk("button", "mini-btn", "Switch to auto", { type: "button" });
        autoBtn.addEventListener("click", async () => {
          autoBtn.disabled = true; const res = await apiPost("/api/mode", { mode: "auto" });
          if (res.ok) { autoBtn.textContent = "Mode: auto"; showNotice(""); } else { autoBtn.disabled = false; if (res.status !== 401) showNotice((res.data && res.data.message) || "Mode switch failed."); }
        });
        acts.appendChild(autoBtn);
      }
      if (app.conversationId) {
        const b = mk("button", "mini-btn", "Copy agy -r", { type: "button" });
        b.addEventListener("click", () => copyText("agy -r " + app.conversationId, b, () => { b._copyTimer = null; b.textContent = "Copy agy -r"; }));
        acts.appendChild(b);
      }
      const fb = mk("button", "mini-btn", "Copy skip-perms flag", { type: "button" });
      fb.addEventListener("click", () => copyText("--dangerously-skip-permissions", fb, () => { fb._copyTimer = null; fb.textContent = "Copy skip-perms flag"; }));
      acts.appendChild(fb); frag.appendChild(acts);
    }
    banner.replaceChildren(frag);
  }

  function syncTurnEl(art, turn, only) {
    art.dataset.status = turn.status || "done";
    const { toolsWrap, toolsSum, toolsBody, reply, banner, foot } = art._refs;
    if (!only || only === "tools") {
      const list = Array.isArray(turn.tools) ? turn.tools : [];
      toolsWrap.hidden = !list.length;
      if (list.length) {
        toolsSum.textContent = renderToolSummary(list);
        if (!toolsWrap._userToggled) toolsWrap.open = turn.status === "running" || list.some((t) => t.state === "error");
        const f = document.createDocumentFragment();
        for (const t of list) {
          const sub = Array.isArray(t.subagents) && t.subagents.length ? " [" + t.subagents.join(", ") + "]" : "";
          const row = mk("div", "step-row", null, { "data-state": t.state || "running" });
          row.append(mk("span", "step-dot", null, { "aria-hidden": "true" }), mk("span", "step-label", (t.label || t.tool_name || "tool") + sub), mk("span", "step-state", t.state || "running"));
          f.appendChild(row);
        }
        toolsBody.replaceChildren(f);
      }
    }
    if (!only || only === "reply") {
      reply.className = turn.reply ? "reply md" : "reply";
      if (turn.reply) reply.replaceChildren(renderMarkdown(turn.reply));
      else if (turn.status === "running") reply.replaceChildren(mk("p", "reply-pending", "Thinking…"));
      else reply.replaceChildren();
    }
    if (!only || only === "banner") renderBanner(banner, turn);
    if (!only || only === "foot") {
      const bits = [];
      if (turn.model) bits.push(modelLabel(turn.model));
      if (turn.metrics && typeof turn.metrics.duration_s === "number") bits.push(turn.metrics.duration_s.toFixed(1) + "s");
      if (turn.metrics && typeof turn.metrics.input_tokens === "number") {
        const out = typeof turn.metrics.output_tokens === "number" ? " / " + fmtTokens(turn.metrics.output_tokens) + " out" : "";
        bits.push(fmtTokens(turn.metrics.input_tokens) + " in" + out);
      }
      foot.hidden = turn.status === "running" || (!bits.length && !turn.reply);
      const frag = document.createDocumentFragment();
      if (bits.length) frag.appendChild(mk("span", "", bits.join(" · ")));
      if (turn.reply && turn.status !== "running") {
        const cp = mk("button", "mini-btn copy-reply-btn", "Copy", { type: "button" });
        cp.addEventListener("click", () => copyText(turn.reply, cp, () => { cp._copyTimer = null; cp.textContent = "Copy"; }));
        frag.appendChild(cp);
      }
      foot.replaceChildren(frag);
    }
  }

  function createTurnEl(turn) {
    const art = mk("article", "turn", null, { "data-turn-id": turn.id }), isVoice = turn.source === "voice";
    const ts = typeof turn.created_at === "number" && Number.isFinite(turn.created_at) ? new Date(turn.created_at * 1000).toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" }) : "";
    const userBox = mk("div", "user-msg"), umeta = mk("div", "user-meta");
    umeta.append(mk("span", "source-tag", isVoice ? "Voice" : "Text", { "data-source": isVoice ? "voice" : "text" }), mk("span", "", ts));
    userBox.append(umeta, mk("p", "prompt-text", turn.prompt || ""));
    const asst = mk("div", "assistant-block"), toolsWrap = mk("details", "tool-group"), toolsSum = mk("summary"), toolsBody = mk("div", "tool-steps");
    toolsSum.addEventListener("click", () => { toolsWrap._userToggled = true; });
    toolsWrap.append(toolsSum, toolsBody);
    const reply = mk("div"), banner = mk("div", "turn-banner"), foot = mk("div", "turn-foot");
    asst.append(toolsWrap, reply, banner, foot); art.append(userBox, asst);
    art._refs = { toolsWrap, toolsSum, toolsBody, reply, banner, foot };
    syncTurnEl(art, turn); return art;
  }

  function buildEmptyState() {
    const box = mk("div", "empty-state"), emb = mk("div", "empty-emblem", null, { "aria-hidden": "true" });
    const brandSvg = document.querySelector(".brand-svg");
    if (brandSvg) emb.appendChild(brandSvg.cloneNode(true));
    const wsLine = [app.cwdDisplay || app.cwd, app.repoBranch].filter(Boolean).join(" · ") || "Workspace connecting…";
    const starters = mk("div", "starter-row");
    for (const prompt of STARTERS) {
      const b = mk("button", "starter-chip", prompt, { type: "button" });
      b.addEventListener("click", () => { dom.composer.value = prompt; draftGen += 1; syncComposerSize(); stopListeningForTyping(); renderHeader(); dom.composer.focus(); });
      starters.appendChild(b);
    }
    box.append(emb, mk("h1", "", "Antigravity Companion"), mk("p", "empty-sub", "Speak to your RayNeo glasses or type below — both share one live session."), mk("div", "empty-ws", wsLine), starters);
    return box;
  }

  function renderAllTurns() {
    withStick(() => {
      turnEls.clear();
      const combined = [...app.turns, ...(app.activeTurn && !app.turns.some((t) => t.id === app.activeTurn.id) ? [app.activeTurn] : [])];
      if (!combined.length) { dom.timelineInner.replaceChildren(buildEmptyState()); return; }
      const f = document.createDocumentFragment();
      for (const t of combined) { const elT = createTurnEl(t); turnEls.set(t.id, elT); f.appendChild(elT); }
      dom.timelineInner.replaceChildren(f);
    });
  }

  function upsertTurnDom(turn) {
    withStick(() => {
      const empty = dom.timelineInner.querySelector(".empty-state");
      if (empty) empty.remove();
      let elT = turnEls.get(turn.id);
      if (elT) syncTurnEl(elT, turn);
      else { elT = createTurnEl(turn); turnEls.set(turn.id, elT); dom.timelineInner.appendChild(elT); }
      while (turnEls.size > MAX_TURNS + (app.activeTurn ? 1 : 0)) {
        const k = turnEls.keys().next().value, old = turnEls.get(k); turnEls.delete(k); if (old) old.remove();
      }
    });
  }

  function applyMeta(d) {
    for (const [k, p] of [["state", "state"], ["conversation_id", "conversationId"], ["cwd", "cwd"], ["cwd_display", "cwdDisplay"], ["repo_branch", "repoBranch"], ["active_tool", "activeTool"], ["permission_mode", "permissionMode"]]) {
      if (typeof d[k] === "string") app[p] = d[k];
    }
    if (typeof d.mode === "string" && d.mode) app.mode = d.mode;
    if (Array.isArray(d.modes) && d.modes.length) app.modes = d.modes.slice();
    if (typeof d.model === "string") app.model = d.model;
    if (Array.isArray(d.models)) app.models = d.models.filter((m) => m && typeof m.id === "string").map((m) => ({ id: m.id, label: m.label || m.id }));
    if (typeof d.skip_permissions === "boolean") app.skipPermissions = d.skip_permissions;
    if ("endpoint" in d) app.endpoint = d.endpoint && typeof d.endpoint === "object" ? { ...d.endpoint } : null;
    if (d.usage && typeof d.usage === "object") app.usage = { ...d.usage, groups: Array.isArray(d.usage.groups) ? d.usage.groups : [] };
    if (Array.isArray(d.subagents)) app.subagents = d.subagents.slice();
    if (typeof d.busy === "boolean") app.busy = d.busy;
    if ("active_source" in d) app.activeSource = d.active_source;
    if ("active_target_id" in d) app.activeTargetId = d.active_target_id;
    if (!isListeningOnly()) autoCancelId = null;
    if (!app.busy || !isListeningOnly()) notifyIdleWaiters();
  }

  function handleSseEvent(eventName, rawData, ctx) {
    let data; try { data = JSON.parse(rawData); } catch (_) { return; }
    if (!data || typeof data !== "object") return;
    const rev = typeof data.rev === "number" ? data.rev : null;
    if (eventName === "state") {
      const isFull = Array.isArray(data.turns), serverChanged = Boolean(data.server_id && data.server_id !== app.serverId);
      if (!ctx.hasSnapshot || serverChanged || (isFull && (rev === null || rev >= app.lastRev))) {
        ctx.hasSnapshot = true; if (data.server_id) app.serverId = data.server_id; if (rev !== null) app.lastRev = rev;
        applyMeta(data);
        if (isFull) { const seen = new Set(); app.turns = data.turns.filter((t) => t && t.id && !seen.has(t.id) && seen.add(t.id)).map(cloneTurn).slice(-MAX_TURNS); }
        if ("active_turn" in data) { app.activeTurn = cloneTurn(data.active_turn); if (app.activeTurn) app.turns = app.turns.filter((t) => t.id !== app.activeTurn.id); }
        renderHeader(); renderAllTurns(); return;
      }
    }
    if (rev !== null && rev <= app.lastRev) return;
    if (rev !== null) app.lastRev = rev;
    if (eventName === "state") {
      applyMeta(data); renderHeader();
      if (!app.turns.length && !app.activeTurn) renderAllTurns();
    } else if (eventName === "turn_start" && data.turn) {
      app.activeTurn = cloneTurn(data.turn); app.turns = app.turns.filter((t) => t.id !== app.activeTurn.id);
      app.busy = true; app.activeSource = app.activeTurn.source || null; app.activeTargetId = app.activeTurn.id || null;
      if (app.state === "idle") app.state = "thinking";
      autoCancelId = null; notifyIdleWaiters(); renderHeader(); upsertTurnDom(app.activeTurn);
    } else if (eventName === "tool" && data.tool) {
      if (typeof data.active_tool === "string") app.activeTool = data.active_tool;
      if (Array.isArray(data.subagents)) app.subagents = data.subagents.slice();
      const target = app.activeTurn && app.activeTurn.id === data.turn_id ? app.activeTurn : app.turns.find((t) => t.id === data.turn_id);
      if (target) {
        const idx = target.tools.findIndex((x) => x.step_index === data.tool.step_index);
        if (idx >= 0) target.tools[idx] = { ...data.tool }; else target.tools.push({ ...data.tool });
        const elT = turnEls.get(target.id); if (elT) withStick(() => syncTurnEl(elT, target, "tools"));
      }
      renderHeader();
    } else if (eventName === "delta" && app.activeTurn && (!data.turn_id || app.activeTurn.id === data.turn_id)) {
      app.activeTurn.reply = typeof data.reply === "string" ? data.reply : "";
      const elT = turnEls.get(app.activeTurn.id);
      if (elT) withStick(() => syncTurnEl(elT, app.activeTurn, "reply")); else upsertTurnDom(app.activeTurn);
    } else if (eventName === "turn_end" && data.turn) {
      const doneTurn = cloneTurn(data.turn);
      if (app.activeTurn && app.activeTurn.id !== doneTurn.id && !app.turns.some((t) => t.id === app.activeTurn.id)) {
        const stale = turnEls.get(app.activeTurn.id); if (stale) stale.remove(); turnEls.delete(app.activeTurn.id);
      }
      app.activeTurn = null;
      const idx = app.turns.findIndex((t) => t.id === doneTurn.id);
      if (idx >= 0) app.turns[idx] = doneTurn; else app.turns.push(doneTurn);
      if (app.turns.length > MAX_TURNS) app.turns = app.turns.slice(-MAX_TURNS);
      app.activeTool = ""; app.subagents = []; app.activeTargetId = null;
      if (app.connected) app.state = "idle";
      renderHeader(); upsertTurnDom(doneTurn);
    } else if (eventName === "reset") {
      app.turns = []; app.activeTurn = null; app.conversationId = ""; clearIdle();
      if (typeof data.mode === "string" && data.mode) app.mode = data.mode;
      app.state = data.state || "idle"; renderHeader(); renderAllTurns();
    }
  }

  const disconnectSSE = () => { connGen += 1; if (reconnectTimer) { clearTimeout(reconnectTimer); reconnectTimer = null; } if (activeAbort) { activeAbort.abort(); activeAbort = null; } };
  const setDisconnected = () => { app.connected = false; app.state = "disconnected"; notifyIdleWaiters(); renderHeader(); };
  const handleUnauthorized = () => { disconnectSSE(); setDisconnected(); openAuthDialog("Token rejected (401). Please paste a valid Bearer token."); };

  async function connectSSE(resetBackoff) {
    disconnectSSE(); if (resetBackoff) backoffMs = 500;
    const tok = getToken(); if (!tok) { setDisconnected(); openAuthDialog(""); return; }
    const myGen = connGen, controller = new AbortController(), ctx = { hasSnapshot: false };
    activeAbort = controller;
    try {
      const resp = await fetch("/api/events", { headers: { Authorization: "Bearer " + tok }, cache: "no-store", signal: controller.signal });
      if (myGen !== connGen) return;
      if (resp.status === 401) { handleUnauthorized(); return; }
      if (!resp.ok || !resp.body) throw new Error("HTTP " + resp.status);
      app.connected = true; backoffMs = 500; showNotice(""); renderHeader();
      const reader = resp.body.getReader(), decoder = new TextDecoder();
      let buf = "", evName = "", dataLines = [];
      const flush = () => { if (dataLines.length) handleSseEvent(evName || "message", dataLines.join("\n"), ctx); evName = ""; dataLines = []; };
      while (true) {
        const { value, done } = await reader.read();
        if (myGen !== connGen) { reader.cancel().catch(() => {}); return; }
        if (done) { buf += decoder.decode(); break; }
        buf += decoder.decode(value, { stream: true });
        for (let nl; (nl = buf.indexOf("\n")) !== -1;) {
          let line = buf.slice(0, nl); buf = buf.slice(nl + 1);
          if (line.endsWith("\r")) line = line.slice(0, -1);
          if (!line) { flush(); continue; }
          if (line.startsWith(":")) continue;
          const col = line.indexOf(":"), field = col === -1 ? line : line.slice(0, col);
          const rawVal = col === -1 ? "" : line.slice(col + 1), val = rawVal.startsWith(" ") ? rawVal.slice(1) : rawVal;
          if (field === "event") evName = val; else if (field === "data") dataLines.push(val);
        }
      }
      flush();
    } catch (_) { if (myGen !== connGen) return; }
    if (myGen === connGen) {
      setDisconnected();
      const delay = backoffMs; backoffMs = Math.min(backoffMs * 2, 5000);
      reconnectTimer = setTimeout(() => { if (myGen === connGen) connectSSE(false); }, delay);
    }
  }

  async function apiPost(path, payload) {
    const tok = getToken(); if (!tok) { handleUnauthorized(); return { ok: false, status: 401, data: null }; }
    try {
      const resp = await fetch(path, { method: "POST", headers: { Authorization: "Bearer " + tok, "Content-Type": "application/json" }, body: JSON.stringify(payload) });
      let data = null; try { data = await resp.json(); } catch (_) {}
      if (resp.status === 401) { handleUnauthorized(); return { ok: false, status: 401, data }; }
      return { ok: resp.ok, status: resp.status, data };
    } catch (err) { return { ok: false, status: 0, data: { message: "Network error: " + err.message } }; }
  }

  async function stopListeningForTyping() {
    if (!isListeningOnly() || !app.activeTargetId || autoCancelId === app.activeTargetId) return;
    const tid = app.activeTargetId; autoCancelId = tid;
    const res = await apiPost("/api/cancel", { target_id: tid, only_listening: true });
    if (!res.ok && autoCancelId === tid) autoCancelId = null;
  }
  function waitForListeningClear(timeoutMs) {
    if (!app.busy) return Promise.resolve(true);
    if (!isListeningOnly()) return Promise.resolve(false);
    return new Promise((resolve) => {
      const done = () => { clearTimeout(timer); resolve(!app.busy); };
      const timer = setTimeout(() => { idleWaiters = idleWaiters.filter((fn) => fn !== check); resolve(!app.busy); }, timeoutMs);
      const check = () => { if (!app.busy || !isListeningOnly()) done(); else idleWaiters.push(check); };
      idleWaiters.push(check);
    });
  }
  async function sendMessage() {
    if (sending || (app.busy && !isListeningOnly())) return;
    const content = dom.composer.value, gen = draftGen;
    if (!content.trim()) return;
    sending = true; renderHeader();
    if (isListeningOnly()) {
      await stopListeningForTyping();
      if (!(await waitForListeningClear(2500))) {
        sending = false; showNotice(app.busy ? "Agent is busy (voice turn active). Draft kept." : "Still stopping voice listen; please retry.");
        renderHeader(); return;
      }
    }
    const res = await apiPost("/api/message", { content }); sending = false;
    if (res.ok) { if (draftGen === gen && dom.composer.value === content) { dom.composer.value = ""; syncComposerSize(); } showNotice(""); stickToBottom = true; }
    else if (res.status === 409) showNotice((res.data && res.data.message) || "Agent is busy (voice turn active). Draft kept.");
    else if (res.status !== 401) showNotice((res.data && res.data.message) || "Failed to send (" + res.status + ").");
    renderHeader();
  }
  async function postControl(path, payload, errMsg, onFail) {
    const res = await apiPost(path, payload);
    if (!res.ok) { if (onFail) onFail(); if (res.status !== 401) showNotice((res.data && res.data.message) || errMsg); } else showNotice("");
    return res;
  }
  dom.timeline.addEventListener("scroll", () => { stickToBottom = dom.timeline.scrollHeight - dom.timeline.scrollTop - dom.timeline.clientHeight < 48; });
  dom.composer.addEventListener("input", () => { draftGen += 1; syncComposerSize(); if (dom.composer.value.trim()) stopListeningForTyping(); renderHeader(); });
  dom.composer.addEventListener("keydown", (e) => { if (!e.isComposing && e.keyCode !== 229 && e.key === "Enter" && !e.shiftKey) { e.preventDefault(); if (!app.busy || isListeningOnly()) dom.form.requestSubmit(); } });
  dom.form.addEventListener("submit", (e) => { e.preventDefault(); sendMessage(); });
  dom.sendBtn.addEventListener("click", () => { if (dom.sendBtn.dataset.kind === "stop" && app.busy && app.activeTargetId) postControl("/api/cancel", { target_id: app.activeTargetId }, "Cancel failed."); });
  dom.modelSelect.addEventListener("change", () => postControl("/api/model", { model: dom.modelSelect.value }, "Model switch failed.", () => { dom.modelSelect.value = app.model || ""; }));
  dom.modeSelect.addEventListener("change", () => postControl("/api/mode", { mode: dom.modeSelect.value }, "Mode switch failed.", () => { dom.modeSelect.value = app.mode; }));
  dom.resetBtn.addEventListener("click", () => postControl("/api/reset", {}, "Reset failed."));
  dom.quotaRefresh.addEventListener("click", async () => {
    if (refreshingQuota) return;
    refreshingQuota = true; renderQuota(); const res = await apiPost("/api/usage/refresh", {}); refreshingQuota = false;
    if (res.ok && res.data) { if (res.data.usage) app.usage = res.data.usage; if (Array.isArray(res.data.models)) app.models = res.data.models; renderHeader(); }
    else { renderQuota(); if (res.status !== 401) showNotice((res.data && res.data.message) || "Quota refresh failed."); }
  });
  dom.quotaPop.addEventListener("beforetoggle", (e) => {
    if (e.newState !== "open") return;
    renderQuota();
    if (!CSS.supports("position-area: block-end")) {
      const r = dom.quotaBtn.getBoundingClientRect();
      dom.quotaPop.style.top = Math.round(r.bottom + 8) + "px"; dom.quotaPop.style.right = Math.max(12, Math.round(window.innerWidth - r.right)) + "px"; dom.quotaPop.style.left = "auto";
    }
  });
  dom.cwdBtn.addEventListener("click", () => { if (app.cwd) copyText(app.cwd, dom.cwdBtn, () => { dom.cwdBtn._copyTimer = null; dom.cwdText.textContent = app.cwdDisplay || app.cwd || "—"; }); });
  dom.copyCidBtn.addEventListener("click", () => { if (app.conversationId) copyText("agy -r " + app.conversationId, dom.copyCidBtn, () => { dom.copyCidBtn._copyTimer = null; dom.copyCidBtn.textContent = cidLabel(); }); });
  dom.tokenBtn.addEventListener("click", () => openAuthDialog(""));
  dom.authCancel.addEventListener("click", () => dom.authDialog.close("cancel"));
  dom.authDialog.addEventListener("close", () => {
    const rv = dom.authDialog.returnValue; dom.authDialog.returnValue = "";
    if (rv === "connect") { const tok = dom.tokenInput.value.trim(); dom.tokenInput.value = ""; if (tok) { setToken(tok); showNotice(""); connectSSE(true); } }
  });
  loadHashToken(); syncComposerSize(); renderHeader(); renderAllTurns(); connectSSE(true);
})();
