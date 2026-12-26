import { MesiBusCanvas } from "/static/bus_canvas.js";

const wsStatus = document.getElementById("ws-status");
const activeAgents = document.getElementById("active-agents");
const eventsSparkline = document.getElementById("events-sparkline");
const eventsPerMin = document.getElementById("events-per-min");
const symbolCounter = document.getElementById("symbol-counter");
const btnSimulate = document.getElementById("btn-simulate");
const btnPause = document.getElementById("btn-pause");
const btnClear = document.getElementById("btn-clear");

const busCanvasEl = document.getElementById("bus-canvas");
const inspector = document.getElementById("inspector");
const inspectorBody = document.getElementById("inspector-body");
const inspectorOpen = document.getElementById("inspector-open");
const inspectorClose = document.getElementById("inspector-close");

const railCount = document.getElementById("rail-count");
const filterChips = document.getElementById("filter-chips");
const agentFilter = document.getElementById("agent-filter");
const feedEl = document.getElementById("feed");

const leaseCount = document.getElementById("lease-count");
const leaseList = document.getElementById("lease-list");
const cacheMatrix = document.getElementById("cache-matrix");

const tabWal = document.getElementById("tab-wal");
const tabTomb = document.getElementById("tab-tomb");
const vaultWal = document.getElementById("vault-wal");
const vaultTomb = document.getElementById("vault-tomb");
const walTableBody = document.querySelector("#wal-table tbody");
const tombstoneCards = document.getElementById("tombstone-cards");

let canvas = null;
let paused = false;
let activeTypeFilter = "ALL";
let activeAgentFilter = "ALL";
let currentSnapshot = { agents: [], leases: [], readers: {}, invalidations: {}, events: [], wal_facts: [], tombstones: [] };
let liveEvents = [];
let eventTimestamps = [];
let leaseSnapshotMs = Date.now();
let reconnectDelay = 800;

function escapeHtml(text) {
  return String(text ?? "")
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;")
    .replace(/'/g, "&#039;");
}

function renderSnapshot(data) {
  currentSnapshot = data || currentSnapshot;
  leaseSnapshotMs = Date.now();

  if (canvas) {
    canvas.updateState(currentSnapshot);
  }

  const agents = currentSnapshot.agents || [];
  activeAgents.textContent = String(agents.length);
  symbolCounter.textContent = `${currentSnapshot.symbol_count || 0} SYMBOLS`;

  // Populate agent dropdown cleanly while preserving selection
  const prevAgent = agentFilter.value || "ALL";
  const ids = new Set(agents.map((a) => a.id));
  for (const ev of liveEvents) {
    const aid = ev?.payload?.agent_id;
    if (aid) ids.add(aid);
  }
  agentFilter.innerHTML = '<option value="ALL">ALL AGENTS</option>';
  for (const id of Array.from(ids).sort()) {
    const opt = document.createElement("option");
    opt.value = id;
    opt.textContent = id;
    agentFilter.appendChild(opt);
  }
  agentFilter.value = ids.has(prevAgent) ? prevAgent : "ALL";
  activeAgentFilter = agentFilter.value;

  renderLeasesAndMatrix();
  renderVault(currentSnapshot.wal_facts || [], currentSnapshot.tombstones || []);
}

function renderLeasesAndMatrix() {
  const leases = currentSnapshot.leases || [];
  const readers = currentSnapshot.readers || {};
  const invalidations = currentSnapshot.invalidations || {};
  const elapsed = Date.now() - leaseSnapshotMs;

  leaseCount.textContent = `${leases.length} lease${leases.length === 1 ? "" : "s"}`;
  leaseList.innerHTML = "";
  if (leases.length === 0) {
    leaseList.innerHTML = '<div class="empty-note">No active write leases.</div>';
  } else {
    for (const l of leases) {
      const rem = Math.max(0, (l.pttl_ms || 0) - elapsed);
      const pct = Math.max(0, Math.min(100, (rem / 30000) * 100));
      const row = document.createElement("div");
      row.className = "lease-row";
      row.innerHTML = `
        <div class="lease-top">
          <span><strong>${escapeHtml(l.file)}</strong>:${escapeHtml(l.symbol)}</span>
          <span><span class="lease-holder">${escapeHtml(l.holder)}</span> · <span class="lease-ttl-text">${(rem / 1000).toFixed(1)}s</span></span>
        </div>
        <div class="ttl-progress"><div class="ttl-fill" style="width:${pct.toFixed(1)}%"></div></div>
      `;
      leaseList.appendChild(row);
    }
  }

  // Build file cache-line matrix
  const fileRows = new Map();
  for (const [fp, rList] of Object.entries(readers)) {
    fileRows.set(fp, { file: fp, state: "S", owner: "—", readers: rList, invs: [] });
  }
  for (const l of leases) {
    const entry = fileRows.get(l.file) || { file: l.file, state: "E", owner: l.holder, readers: [], invs: [] };
    entry.state = "E";
    entry.owner = l.holder;
    fileRows.set(l.file, entry);
  }
  for (const [aid, fields] of Object.entries(invalidations)) {
    for (const [field, diff] of Object.entries(fields)) {
      const fp = field.split(":")[0];
      const entry = fileRows.get(fp) || { file: fp, state: "I", owner: "—", readers: [], invs: [] };
      entry.state = "I";
      entry.invs.push(`${aid}: ${field} (${diff})`);
      fileRows.set(fp, entry);
    }
  }

  if (fileRows.size === 0) {
    cacheMatrix.innerHTML = '<div class="empty-note">No active cache-lines tracked yet.</div>';
    return;
  }

  let html = '<table class="cache-table"><thead><tr><th>FILE</th><th>MESI</th><th>OWNER / READERS</th></tr></thead><tbody>';
  for (const row of fileRows.values()) {
    const info = row.invs.length
      ? `${row.invs.length} stale invalidation(s)`
      : `owner=${escapeHtml(row.owner)} · readers=[${escapeHtml(row.readers.join(", "))}]`;
    html += `<tr><td>${escapeHtml(row.file)}</td><td><span class="mesi-pill ${row.state}">${row.state}</span></td><td>${info}</td></tr>`;
  }
  html += "</tbody></table>";
  cacheMatrix.innerHTML = html;
}

function renderVault(facts, tombstones) {
  walTableBody.innerHTML = "";
  if (facts.length === 0) {
    walTableBody.innerHTML = '<tr><td colspan="3" class="empty-note">No WAL invariants recorded.</td></tr>';
  } else {
    for (const f of facts) {
      const tr = document.createElement("tr");
      tr.innerHTML = `<td>${escapeHtml(f.k)}</td><td>${escapeHtml(f.v)}</td><td>${escapeHtml(f.author || "—")}</td>`;
      walTableBody.appendChild(tr);
    }
  }

  tombstoneCards.innerHTML = "";
  if (tombstones.length === 0) {
    tombstoneCards.innerHTML = '<div class="empty-note">No tombstones recorded.</div>';
  } else {
    for (const t of tombstones) {
      const card = document.createElement("div");
      card.className = "tombstone-card";
      card.innerHTML = `
        <div class="summary">${escapeHtml(t.summary)}</div>
        <div class="error-sig">${escapeHtml(t.error_sig)}</div>
      `;
      tombstoneCards.appendChild(card);
    }
  }
}

function renderFeed() {
  const filtered = liveEvents.filter((ev) => {
    const type = (ev.type || "").toUpperCase();
    const agent = ev.payload?.agent_id || "";
    const typeMatch = activeTypeFilter === "ALL" || type === activeTypeFilter;
    const agentMatch = activeAgentFilter === "ALL" || agent === activeAgentFilter;
    return typeMatch && agentMatch;
  });

  railCount.textContent = `${filtered.length} event${filtered.length === 1 ? "" : "s"}`;
  feedEl.innerHTML = "";
  if (filtered.length === 0) {
    feedEl.innerHTML = '<div class="empty-note">Waiting for bus signals...</div>';
    return;
  }

  for (const ev of filtered.slice(-80).reverse()) {
    const type = (ev.type || "EVENT").toUpperCase();
    const p = ev.payload || {};
    const agent = p.agent_id || "bus";
    const item = document.createElement("div");
    item.className = `feed-item ${type}`;

    let bodyHtml = "";
    if (type === "AST_SIG_CHANGED") {
      bodyHtml = `
        <div><strong>${escapeHtml(p.rel_path || "")}:${escapeHtml(p.symbol || "")}</strong></div>
        <div class="diff-preview">
          <span class="diff-removed">- ${escapeHtml(p.old_sig || "(none)")}</span>
          <span class="diff-added">+ ${escapeHtml(p.new_sig || "")}</span>
        </div>
      `;
    } else if (type === "INTENT") {
      bodyHtml = `<div><strong>${escapeHtml(p.file || "")}:${escapeHtml(p.symbol || "")}</strong></div><div>${escapeHtml(p.plan || "")}</div>`;
    } else if (type === "GUIDANCE") {
      bodyHtml = `<div>${escapeHtml(p.msg || "")}</div>`;
    } else if (type === "TOMBSTONE") {
      bodyHtml = `<div>${escapeHtml(p.summary || "")}</div><div class="diff-removed">${escapeHtml(p.error_sig || "")}</div>`;
    } else {
      bodyHtml = `<div>${escapeHtml(JSON.stringify(p))}</div>`;
    }

    item.innerHTML = `
      <div class="feed-meta">
        <span class="feed-type">${escapeHtml(type)}</span>
        <span class="feed-agent">${escapeHtml(agent)}</span>
      </div>
      <div class="feed-body">${bodyHtml}</div>
    `;
    feedEl.appendChild(item);
  }
}

function updateSparkline() {
  const now = Date.now();
  eventTimestamps = eventTimestamps.filter((t) => now - t <= 60000);
  eventsPerMin.textContent = String(eventTimestamps.length);

  const ctx = eventsSparkline.getContext("2d");
  const w = eventsSparkline.width;
  const h = eventsSparkline.height;
  ctx.clearRect(0, 0, w, h);

  const buckets = new Array(12).fill(0);
  for (const t of eventTimestamps) {
    const age = now - t;
    const idx = Math.min(11, Math.max(0, 11 - Math.floor(age / 5000)));
    buckets[idx] += 1;
  }
  const maxVal = Math.max(1, ...buckets);
  ctx.strokeStyle = "#00e5ff";
  ctx.lineWidth = 1.5;
  ctx.beginPath();
  buckets.forEach((val, idx) => {
    const x = (idx / 11) * (w - 4) + 2;
    const y = h - 3 - (val / maxVal) * (h - 6);
    if (idx === 0) ctx.moveTo(x, y);
    else ctx.lineTo(x, y);
  });
  ctx.stroke();
}

function pushEvent(ev) {
  liveEvents.push(ev);
  if (liveEvents.length > 200) liveEvents = liveEvents.slice(-200);
  eventTimestamps.push(Date.now());
  updateSparkline();
  renderFeed();
  if (canvas) canvas.triggerPulse(ev);
}

function handleWsPayload(raw) {
  if (paused) return;
  let msg;
  try {
    msg = JSON.parse(raw);
  } catch {
    return;
  }

  if (msg.type === "SNAPSHOT" && msg.data) {
    liveEvents = (msg.data.events || []).slice();
    renderSnapshot(msg.data);
    renderFeed();
  } else if (msg.type === "BUS_EVENT") {
    const ev = msg.event || msg.data;
    if (ev) pushEvent(ev);
  } else if (msg.type === "STATE_UPDATE" && msg.data) {
    renderSnapshot(msg.data);
  }
}

function connectWS() {
  const proto = location.protocol === "https:" ? "wss:" : "ws:";
  const ws = new WebSocket(`${proto}//${location.host}/ws/live`);

  ws.onopen = () => {
    reconnectDelay = 800;
    wsStatus.textContent = "LIVE";
    wsStatus.className = "live";
  };

  ws.onmessage = (ev) => handleWsPayload(ev.data);

  ws.onclose = () => {
    wsStatus.textContent = "RECONNECTING";
    wsStatus.className = "reconnecting";
    setTimeout(connectWS, reconnectDelay);
    reconnectDelay = Math.min(15000, Math.floor(reconnectDelay * 1.6));
  };
}

function showInspector(node) {
  inspector.classList.add("open");
  inspectorBody.innerHTML = `
    <div class="insp-row"><span class="insp-k">Kind</span><span class="insp-v">${escapeHtml(node.kind)}</span></div>
    <div class="insp-row"><span class="insp-k">ID</span><span class="insp-v">${escapeHtml(node.id)}</span></div>
    <div class="insp-row"><span class="insp-k">MESI State</span><span class="insp-v"><span class="mesi-pill ${escapeHtml(node.state)}">${escapeHtml(node.state)}</span></span></div>
    <pre class="diff-preview">${escapeHtml(JSON.stringify(node.data, null, 2))}</pre>
  `;
}

async function initMissionControl() {
  canvas = new MesiBusCanvas(busCanvasEl, showInspector);

  try {
    const resp = await fetch("/api/snapshot");
    if (resp.ok) {
      const snap = await resp.json();
      liveEvents = (snap.events || []).slice();
      renderSnapshot(snap);
      renderFeed();
    }
  } catch {
    // WebSocket will hydrate once connected
  }

  connectWS();
  setInterval(renderLeasesAndMatrix, 100);
  setInterval(updateSparkline, 1000);

  btnSimulate.addEventListener("click", async () => {
    await fetch("/api/simulate", { method: "POST" });
  });

  btnPause.addEventListener("click", () => {
    paused = !paused;
    btnPause.textContent = paused ? "Resume Stream" : "Pause Stream";
    btnPause.classList.toggle("active", paused);
  });

  btnClear.addEventListener("click", () => {
    liveEvents = [];
    eventTimestamps = [];
    updateSparkline();
    renderFeed();
  });

  filterChips.addEventListener("click", (ev) => {
    const btn = ev.target.closest(".chip");
    if (!btn) return;
    activeTypeFilter = btn.dataset.filter || "ALL";
    filterChips.querySelectorAll(".chip").forEach((c) => c.classList.toggle("active", c === btn));
    renderFeed();
  });

  agentFilter.addEventListener("change", () => {
    activeAgentFilter = agentFilter.value || "ALL";
    renderFeed();
  });

  tabWal.addEventListener("click", () => {
    tabWal.classList.add("active");
    tabTomb.classList.remove("active");
    vaultWal.hidden = false;
    vaultTomb.hidden = true;
  });

  tabTomb.addEventListener("click", () => {
    tabTomb.classList.add("active");
    tabWal.classList.remove("active");
    vaultTomb.hidden = false;
    vaultWal.hidden = true;
  });

  inspectorOpen.addEventListener("click", () => inspector.classList.add("open"));
  inspectorClose.addEventListener("click", () => inspector.classList.remove("open"));
}

initMissionControl();
