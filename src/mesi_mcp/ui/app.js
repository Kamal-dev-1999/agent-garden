import { MesiBusCanvas, SequenceTimelineRenderer } from "/static/bus_canvas.js";

function escapeHtml(text) {
  return String(text ?? "")
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;")
    .replace(/'/g, "&#039;");
}

function formatDuration(sec) {
  const s = Math.max(0, Math.floor(Number(sec) || 0));
  const mm = String(Math.floor(s / 60)).padStart(2, "0");
  const ss = String(s % 60).padStart(2, "0");
  return `${mm}:${ss}`;
}

const dom = {
  repoPill: document.getElementById("repo-pill"),
  watcherBadge: document.getElementById("watcher-badge"),
  watcherStatus: document.getElementById("watcher-status"),
  btnRestartWatcher: document.getElementById("btn-restart-watcher"),
  wsStatus: document.getElementById("ws-status"),
  providerHealthPill: document.getElementById("provider-health-pill"),
  runningCount: document.getElementById("running-count"),
  activeAgents: document.getElementById("active-agents"),
  eventsPerMin: document.getElementById("events-per-min"),
  roiPreempted: document.getElementById("roi-preempted"),
  roiBlast: document.getElementById("roi-blast"),
  roiTokensSaved: document.getElementById("roi-tokens-saved"),
  eventsSparkline: document.getElementById("events-sparkline"),

  btnStopAll: document.getElementById("btn-stop-all"),
  btnSimulate: document.getElementById("btn-simulate"),
  btnResetBus: document.getElementById("btn-reset-bus"),
  btnPause: document.getElementById("btn-pause"),
  btnClear: document.getElementById("btn-clear"),

  // Responsive drawer toggles & canvas zoom toolbar (index.html shell)
  appRoot: document.getElementById("app"),
  btnToggleFleet: document.getElementById("btn-toggle-fleet"),
  btnToggleRail: document.getElementById("btn-toggle-rail"),
  btnMobileFleet: document.getElementById("btn-mobile-fleet"),
  btnMobileRail: document.getElementById("btn-mobile-rail"),
  drawerBackdrop: document.getElementById("drawer-backdrop"),
  fleetSidebar: document.getElementById("fleet-sidebar"),
  scopeRail: document.getElementById("scope-rail"),
  btnCollapseFleet: document.getElementById("btn-collapse-fleet"),
  btnCollapseRail: document.getElementById("btn-collapse-rail"),
  btnZoomIn: document.getElementById("btn-zoom-in"),
  btnZoomOut: document.getElementById("btn-zoom-out"),
  btnZoomReset: document.getElementById("btn-zoom-reset"),

  repoDirInput: document.getElementById("repo-dir-input"),
  btnBrowseRepo: document.getElementById("btn-browse-repo"),
  btnCheckRepo: document.getElementById("btn-check-repo"),
  btnClearRecent: document.getElementById("btn-clear-recent"),
  repoPresets: document.getElementById("repo-presets"),
  repoStatusBadge: document.getElementById("repo-status-badge"),

  workspaceModal: document.getElementById("workspace-modal"),
  btnCloseWorkspaceModal: document.getElementById("btn-close-workspace-modal"),
  workspaceQuickPlaces: document.getElementById("workspace-quick-places"),
  workspaceRoots: document.getElementById("workspace-roots"),
  btnDirUp: document.getElementById("btn-dir-up"),
  workspacePathInput: document.getElementById("workspace-path-input"),
  btnDirGo: document.getElementById("btn-dir-go"),
  workspaceDirList: document.getElementById("workspace-dir-list"),
  workspaceSelectedPreview: document.getElementById("workspace-selected-preview"),
  btnCancelWorkspace: document.getElementById("btn-cancel-workspace"),
  btnConfirmWorkspace: document.getElementById("btn-confirm-workspace"),

  countDec: document.getElementById("count-dec"),
  countInc: document.getElementById("count-inc"),
  agentCountInput: document.getElementById("agent-count-input"),
  countChips: document.querySelectorAll(".count-chip"),
  agentSlotsSummary: document.getElementById("agent-slots-summary"),
  modelSelect: document.getElementById("model-select"),
  timeoutInput: document.getElementById("timeout-input"),
  maxConcurrentInput: document.getElementById("max-concurrent-input"),
  staggerInput: document.getElementById("stagger-input"),
  maxRetriesInput: document.getElementById("max-retries-input"),
  cooldownInput: document.getElementById("cooldown-input"),
  autoFallbackCheck: document.getElementById("auto-fallback-check"),
  sharedGoalInput: document.getElementById("shared-goal-input"),
  autoInitCheck: document.getElementById("auto-init-check"),
  restartWatcherCheck: document.getElementById("restart-watcher-check"),
  agentSlots: document.getElementById("agent-slots"),
  btnLaunchFleet: document.getElementById("btn-launch-fleet"),
  launchFeedback: document.getElementById("launch-feedback"),

  rosterSummary: document.getElementById("roster-summary"),
  fleetRoster: document.getElementById("fleet-roster"),

  viewTabs: document.querySelectorAll(".view-tab"),
  tabGraph: document.getElementById("tab-graph"),
  tabComms: document.getElementById("tab-comms"),
  tabLogs: document.getElementById("tab-logs"),
  tabVault: document.getElementById("tab-vault"),
  busCanvas: document.getElementById("bus-canvas"),
  sequenceCanvas: document.getElementById("sequence-canvas"),
  symbolCounter: document.getElementById("symbol-counter"),
  commsStatsPill: document.getElementById("comms-stats-pill"),
  toggleShowGraph: document.getElementById("toggle-show-graph"),
  toggleShowFiles: document.getElementById("toggle-show-files"),

  commsPairFilter: document.getElementById("comms-pair-filter"),
  commsThreadCount: document.getElementById("comms-thread-count"),
  commsThreads: document.getElementById("comms-threads"),

  logAgentSelect: document.getElementById("log-agent-select"),
  btnLogRefresh: document.getElementById("btn-log-refresh"),
  logAutoscroll: document.getElementById("log-autoscroll"),
  btnLogStopAgent: document.getElementById("btn-log-stop-agent"),
  logOutput: document.getElementById("log-output"),

  leaseCount: document.getElementById("lease-count"),
  leaseList: document.getElementById("lease-list"),
  cacheMatrix: document.getElementById("cache-matrix"),
  tabWal: document.getElementById("tab-wal"),
  tabTomb: document.getElementById("tab-tomb"),
  vaultWal: document.getElementById("vault-wal"),
  vaultTomb: document.getElementById("vault-tomb"),
  walTableBody: document.querySelector("#wal-table tbody"),
  tombstoneCards: document.getElementById("tombstone-cards"),

  railCount: document.getElementById("rail-count"),
  filterChips: document.getElementById("filter-chips"),
  agentFilter: document.getElementById("agent-filter"),
  guideTarget: document.getElementById("guide-target"),
  guideMsgInput: document.getElementById("guide-msg-input"),
  guideFactKey: document.getElementById("guide-fact-key"),
  guideFactVal: document.getElementById("guide-fact-val"),
  btnSendGuide: document.getElementById("btn-send-guide"),
  feed: document.getElementById("feed"),

  inspector: document.getElementById("inspector"),
  inspectorOpen: document.getElementById("inspector-open"),
  inspectorClose: document.getElementById("inspector-close"),
  inspectorTitle: document.getElementById("inspector-title"),
  inspectorBody: document.getElementById("inspector-body"),
};

let busCanvas = null;
let seqRenderer = null;
let configModels = ["nvidia/nvidia/nemotron-3.5-lightning-30b-a3b"];
let currentSnapshot = {
  agents: [],
  managed_agents: [],
  watcher: { status: "stopped", pid: null, repo_dir: "", managed: false },
  rate_limits: { providers: {}, defaults: {} },
  leases: [],
  readers: {},
  invalidations: {},
  symbol_count: 0,
  symbols: [],
  events: [],
  wal_facts: [],
  tombstones: [],
};
let liveEvents = [];
let eventTimestamps = [];
let leaseSnapshotMs = Date.now();
let activeTypeFilter = "ALL";
let activeAgentFilter = "ALL";
let activeTab = "graph";
let paused = false;
let autoScrollLogs = true;
let showFiles = true;
let showGraph = true;
let lastGraphNodeCount = -1;
let selectedLogAgent = "";
let logPollHandle = null;
let reconnectDelay = 800;

// Single tracked WebSocket lifecycle (clean exponential-backoff reconnect)
let ws = null;
let wsReconnectTimer = null;

// Paused-stream event buffer (flushed on resume)
let eventBuffer = [];

// Stored 1s ticker interval handle
let tickerHandle = null;

let zoomLevel = 1;

async function apiGet(url, params = null) {
  const u = new URL(url, location.origin);
  if (params) {
    for (const [k, v] of Object.entries(params)) {
      u.searchParams.set(k, String(v));
    }
  }
  const resp = await fetch(u);
  const data = await resp.json().catch(() => ({}));
  if (!resp.ok) {
    throw new Error(data.detail || `HTTP ${resp.status}`);
  }
  return data;
}

async function apiPost(url, body = {}) {
  const resp = await fetch(url, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body),
  });
  const data = await resp.json().catch(() => ({}));
  if (!resp.ok) {
    throw new Error(data.detail || `HTTP ${resp.status}`);
  }
  return data;
}

function setFeedback(text, kind = "neutral") {
  if (!dom.launchFeedback) return;
  dom.launchFeedback.textContent = text;
  dom.launchFeedback.className = `launch-feedback ${kind}`;
}

function setAgentCount(raw) {
  const count = Math.max(1, Math.min(8, parseInt(raw, 10) || 3));
  if (dom.agentCountInput) dom.agentCountInput.value = String(count);
  if (dom.agentSlotsSummary) {
    dom.agentSlotsSummary.textContent = `${count} agent${count === 1 ? "" : "s"}`;
  }
  if (dom.btnLaunchFleet) {
    dom.btnLaunchFleet.innerHTML = `&#9654; Launch ${count} Agent${count === 1 ? "" : "s"}`;
  }
  dom.countChips.forEach((chip) => {
    chip.classList.toggle("active", Number(chip.dataset.count) === count);
  });
  rebuildAgentSlots(count);
}

function rebuildAgentSlots(count) {
  if (!dom.agentSlots) return;
  const existing = Array.from(dom.agentSlots.querySelectorAll(".agent-slot")).map((card) => ({
    id: card.querySelector(".slot-id")?.value || "",
    model: card.querySelector(".slot-model")?.value || "",
    role: card.querySelector(".slot-role")?.value || "",
    prompt: card.querySelector(".slot-prompt")?.value || "",
  }));

  const defaultModel = dom.modelSelect?.value || configModels[0];
  dom.agentSlots.innerHTML = "";
  for (let i = 0; i < count; i++) {
    const prev = existing[i] || {};
    const aid = prev.id || `agent-${i + 1}`;
    const selectedModel = prev.model && configModels.includes(prev.model) ? prev.model : defaultModel;
    const card = document.createElement("div");
    card.className = "agent-slot";

    const optionsHtml = configModels
      .map(
        (m) =>
          `<option value="${escapeHtml(m)}"${m === selectedModel ? " selected" : ""}>${escapeHtml(m)}</option>`,
      )
      .join("");

    card.innerHTML = `
      <div class="slot-top">
        <input class="input slot-id" type="text" value="${escapeHtml(aid)}" placeholder="agent-${i + 1}" />
        <input class="input slot-role" type="text" value="${escapeHtml(prev.role || "")}" placeholder="Role (optional)" />
      </div>
      <select class="input select-input slot-model">${optionsHtml}</select>
      <textarea class="input slot-prompt" placeholder="Custom prompt (leave blank for autonomous coordination)">${escapeHtml(prev.prompt || "")}</textarea>
    `;
    dom.agentSlots.appendChild(card);
  }
}

const RECENT_WORKSPACES_KEY = "mesi_recent_workspaces_v1";
const LAST_WORKSPACE_KEY = "mesi_last_workspace_v1";
let modalCurrentPath = "";
let modalParentPath = null;
let modalSelectedPath = "";

function getRecentWorkspaces() {
  try {
    const raw = localStorage.getItem(RECENT_WORKSPACES_KEY);
    const parsed = JSON.parse(raw || "[]");
    return Array.isArray(parsed) ? parsed.filter((x) => typeof x === "string" && x.trim()) : [];
  } catch {
    return [];
  }
}

function renderRecentWorkspaces() {
  if (!dom.repoPresets) return;
  const list = getRecentWorkspaces();
  if (list.length === 0) {
    dom.repoPresets.innerHTML = "";
    dom.repoPresets.hidden = true;
    if (dom.btnClearRecent) dom.btnClearRecent.hidden = true;
    return;
  }
  dom.repoPresets.hidden = false;
  if (dom.btnClearRecent) dom.btnClearRecent.hidden = false;
  dom.repoPresets.innerHTML = list
    .map((p) => {
      const label = p.split(/[\\/]/).filter(Boolean).pop() || p;
      return `<button class="repo-preset chip-btn" data-repo="${escapeHtml(p)}" title="${escapeHtml(p)}" type="button">${escapeHtml(label)}</button>`;
    })
    .join("");
}

function recordUserWorkspace(path) {
  const clean = (path || "").trim();
  if (!clean) return;
  try {
    localStorage.setItem(LAST_WORKSPACE_KEY, clean);
    const next = [clean, ...getRecentWorkspaces().filter((x) => x !== clean)].slice(0, 4);
    localStorage.setItem(RECENT_WORKSPACES_KEY, JSON.stringify(next));
  } catch {
    // Ignore storage quota errors
  }
  renderRecentWorkspaces();
}

function clearRecentWorkspaces() {
  try {
    localStorage.removeItem(RECENT_WORKSPACES_KEY);
    localStorage.removeItem(LAST_WORKSPACE_KEY);
  } catch {
    // Ignore storage errors
  }
  renderRecentWorkspaces();
}

function updateModalSelection(path) {
  modalSelectedPath = path || modalCurrentPath || "";
  if (dom.workspaceSelectedPreview) {
    dom.workspaceSelectedPreview.textContent = modalSelectedPath || "—";
    dom.workspaceSelectedPreview.title = modalSelectedPath;
  }
  dom.workspaceDirList?.querySelectorAll(".dir-row").forEach((row) => {
    row.classList.toggle("selected", row.dataset.path === modalSelectedPath);
  });
}

async function browseWorkspaceDir(targetPath = "") {
  if (!dom.workspaceDirList) return;
  dom.workspaceDirList.innerHTML = '<div class="empty-note">Loading folders...</div>';
  try {
    const res = await apiGet("/api/fs/browse", targetPath ? { path: targetPath } : null);
    modalCurrentPath = res.current_path || "";
    modalParentPath = res.parent_path ?? null;
    if (dom.workspacePathInput) dom.workspacePathInput.value = modalCurrentPath;
    if (dom.btnDirUp) dom.btnDirUp.disabled = modalParentPath === null;

    if (dom.workspaceQuickPlaces) {
      dom.workspaceQuickPlaces.innerHTML = (res.quick_places || [])
        .map(
          (q) =>
            `<button class="chip-btn dir-jump" data-path="${escapeHtml(q.path)}" type="button">${escapeHtml(q.label)}</button>`,
        )
        .join("");
    }
    if (dom.workspaceRoots) {
      dom.workspaceRoots.innerHTML = (res.roots || [])
        .map(
          (r) =>
            `<button class="chip-btn dir-jump" data-path="${escapeHtml(r.path)}" type="button">${escapeHtml(r.label)}</button>`,
        )
        .join("");
    }

    const entries = res.entries || [];
    if (entries.length === 0) {
      dom.workspaceDirList.innerHTML =
        '<div class="empty-note">No visible subfolders here — click "Use This Workspace" to select this folder.</div>';
    } else {
      dom.workspaceDirList.innerHTML = entries
        .map((e) => {
          const badges = [
            e.is_git ? '<span class="dir-badge git">git</span>' : "",
            e.has_package_json ? '<span class="dir-badge">node</span>' : "",
            e.has_pyproject ? '<span class="dir-badge">python</span>' : "",
            e.has_opencode_json ? '<span class="dir-badge mcp">mcp</span>' : "",
          ].join("");
          return `
            <button class="dir-row" data-path="${escapeHtml(e.path)}" type="button">
              <span class="dir-name">&#128193; ${escapeHtml(e.name)}</span>
              <span class="dir-badges">${badges}</span>
            </button>
          `;
        })
        .join("");
    }
    updateModalSelection(modalCurrentPath);
  } catch (err) {
    dom.workspaceDirList.innerHTML = `<div class="empty-note">Cannot open folder: ${escapeHtml(err.message)}</div>`;
  }
}

async function openWorkspaceModal() {
  if (!dom.workspaceModal) return;
  dom.workspaceModal.hidden = false;
  const current = dom.repoDirInput?.value.trim() || "";
  try {
    await browseWorkspaceDir(current);
  } catch {
    await browseWorkspaceDir("");
  }
  // If typed path didn't exist, fall back cleanly to home directory
  if (!modalCurrentPath && current) {
    await browseWorkspaceDir("");
  }
}

function closeWorkspaceModal() {
  if (dom.workspaceModal) dom.workspaceModal.hidden = true;
}

async function checkRepo() {
  const path = dom.repoDirInput?.value.trim() || "";
  if (!dom.repoStatusBadge) return;
  if (!path) {
    dom.repoStatusBadge.textContent = "No workspace selected — click Browse or enter a folder path";
    dom.repoStatusBadge.className = "repo-badge neutral";
    return;
  }
  try {
    const res = await apiGet("/api/repo/check", { path });
    if (!res.exists) {
      dom.repoStatusBadge.textContent = `Missing folder: ${res.path}`;
      dom.repoStatusBadge.className = "repo-badge invalid";
      return;
    }
    if (dom.repoDirInput) dom.repoDirInput.value = res.path;
    recordUserWorkspace(res.path);
    refreshGraphOverlay(res.path);
    const flags = [
      res.is_git ? "git ok" : "no .git",
      res.has_opencode_json ? "opencode.json ok" : "needs opencode.json (auto-init ready)",
      res.has_agents_md ? "AGENTS.md ok" : "needs AGENTS.md (auto-init ready)",
    ];
    dom.repoStatusBadge.textContent = `${res.path} · ${flags.join(" · ")}`;
    dom.repoStatusBadge.className =
      res.has_opencode_json && res.has_agents_md ? "repo-badge valid" : "repo-badge warn";
  } catch (err) {
    dom.repoStatusBadge.textContent = `Error: ${err.message}`;
    dom.repoStatusBadge.className = "repo-badge invalid";
  }
}

function renderWatcherAndRepo(snapshot) {
  const w = snapshot.watcher || {};
  const repoLabel = w.repo_dir || dom.repoDirInput?.value.trim() || "";
  if (dom.repoPill) {
    if (repoLabel) {
      dom.repoPill.textContent = repoLabel.split(/[\\/]/).filter(Boolean).pop() || repoLabel;
      dom.repoPill.title = repoLabel;
      dom.repoPill.className = "pill pill-info";
    } else {
      dom.repoPill.textContent = "no workspace";
      dom.repoPill.title = "Select a target workspace";
      dom.repoPill.className = "pill pill-muted";
    }
  }

  const externalActive = w.status !== "running" && (snapshot.symbol_count || 0) > 0;
  if (dom.watcherStatus) {
    dom.watcherStatus.textContent =
      w.status === "running"
        ? `pid ${w.pid}`
        : externalActive
          ? "active (ext)"
          : "offline";
  }
  if (dom.watcherBadge) {
    dom.watcherBadge.className =
      w.status === "running" || externalActive ? "pill pill-ok" : "pill pill-off";
  }

  renderProviderHealth(snapshot);
}

function renderProviderHealth(snapshot) {
  if (!dom.providerHealthPill) return;
  const providers = snapshot?.rate_limits?.providers || {};
  const entries = Object.values(providers);
  if (entries.length === 0) {
    dom.providerHealthPill.textContent = "RATE: READY";
    dom.providerHealthPill.className = "pill pill-muted";
    return;
  }
  const nowSec = Date.now() / 1000;
  const throttled = entries.filter((p) => p.cooldown_until && p.cooldown_until > nowSec);
  if (throttled.length > 0) {
    const p = throttled[0];
    const rem = Math.ceil(Math.max(0, p.cooldown_until - nowSec));
    dom.providerHealthPill.textContent = `${String(p.provider || "API").toUpperCase()} COOLDOWN ${rem}s`;
    dom.providerHealthPill.className = "pill pill-warn";
    return;
  }
  const activeCount = entries.reduce((acc, p) => acc + (p.in_flight_count || 0), 0);
  const total429 = entries.reduce((acc, p) => acc + (p.total_429_incidents || 0), 0);
  if (total429 > 0 && activeCount > 0) {
    dom.providerHealthPill.textContent = `RATE: ${activeCount} ACTIVE (${total429}×429)`;
    dom.providerHealthPill.className = "pill pill-info";
  } else if (activeCount > 0) {
    dom.providerHealthPill.textContent = `RATE: ${activeCount} ACTIVE`;
    dom.providerHealthPill.className = "pill pill-ok";
  } else {
    dom.providerHealthPill.textContent = total429 > 0 ? `RATE: READY (${total429}×429)` : "RATE: READY";
    dom.providerHealthPill.className = "pill pill-muted";
  }
}

function renderFleetRoster(snapshot) {
  if (!dom.fleetRoster) return;
  const managed = snapshot.managed_agents || [];
  const busMap = new Map((snapshot.agents || []).map((a) => [a.id, a]));
  const msgCounts = new Map();
  for (const ev of liveEvents) {
    const aid = ev?.payload?.agent_id;
    if (aid) msgCounts.set(aid, (msgCounts.get(aid) || 0) + 1);
  }

  // Merge managed processes first, then external bus peers
  const rows = [];
  const seen = new Set();
  for (const m of managed) {
    seen.add(m.id);
    const b = busMap.get(m.id) || {};
    rows.push({ ...b, ...m, managed: true, msgs: msgCounts.get(m.id) || 0 });
  }
  for (const b of snapshot.agents || []) {
    if (!seen.has(b.id)) {
      rows.push({
        id: b.id,
        status: "external",
        pid: null,
        model: "",
        role: "bus peer",
        elapsed_s: 0,
        leases: b.leases || 0,
        readers: b.readers || 0,
        invalidations: b.invalidations || 0,
        managed: false,
        msgs: msgCounts.get(b.id) || 0,
      });
    }
  }

  const activeStatuses = new Set(["running", "queued", "cooling_down", "retrying"]);
  const activeTotal = rows.filter((r) => activeStatuses.has(r.status)).length;
  const runningTotal = rows.filter((r) => r.status === "running").length;
  if (dom.runningCount) dom.runningCount.textContent = String(runningTotal);
  if (dom.rosterSummary) {
    const queuedTotal = rows.filter((r) => r.status === "queued" || r.status === "cooling_down" || r.status === "retrying").length;
    dom.rosterSummary.textContent = queuedTotal > 0
      ? `${runningTotal} run / ${queuedTotal} wait / ${rows.length} total`
      : `${runningTotal} running / ${rows.length} total`;
  }

  // Update Log Agent dropdown preserving selection
  if (dom.logAgentSelect) {
    const prev = dom.logAgentSelect.value || selectedLogAgent;
    const managedOnly = rows.filter((r) => r.managed);
    dom.logAgentSelect.innerHTML = '<option value="">Select a launched agent...</option>';
    for (const r of managedOnly) {
      const opt = document.createElement("option");
      opt.value = r.id;
      opt.textContent = `${r.id} (${r.status})`;
      dom.logAgentSelect.appendChild(opt);
    }
    if (prev && managedOnly.some((r) => r.id === prev)) {
      dom.logAgentSelect.value = prev;
    }
  }

  if (rows.length === 0) {
    dom.fleetRoster.innerHTML =
      '<div class="empty-note">Configure count above and click Launch, or click Simulate.</div>';
    return;
  }

  const nowSec = Date.now() / 1000;
  dom.fleetRoster.innerHTML = rows
    .map((a) => {
      const st = a.status || "external";
      const isPaused = Boolean(a.paused);
      const isActive = activeStatuses.has(st);
      const isRateLimited = Boolean(a.rate_limited || st === "cooling_down");
      const cardCls = isPaused ? `${st} paused` : (isRateLimited && st === "running" ? `${st} rate_limited` : st);
      let badgeLabel = isPaused ? "paused" : st;
      if (!isPaused && st === "cooling_down" && a.cooldown_until) {
        const rem = Math.max(0, Math.ceil(a.cooldown_until - nowSec));
        badgeLabel = `cooldown ${rem}s`;
      } else if (!isPaused && st === "running" && a.rate_limited) {
        badgeLabel = `429 retry`;
      } else if (!isPaused && st === "queued") {
        badgeLabel = "queued";
      }

      const badgeCls =
        isPaused
          ? "offline"
          : st === "running" && a.rate_limited
            ? "warning"
            : st === "running"
              ? "online"
              : st === "cooling_down" || st === "retrying"
                ? "warning"
                : st === "queued"
                  ? "queued"
                  : st === "completed"
                    ? "completed"
                    : st === "killed" || st === "failed" || st === "timed_out"
                      ? "offline"
                      : "idle";
      const pauseBtn = isPaused
        ? `<button class="btn btn-xs btn-accent-outline roster-resume" data-id="${escapeHtml(a.id)}" type="button">Resume</button>`
        : `<button class="btn btn-xs btn-warn-outline roster-pause" data-id="${escapeHtml(a.id)}" type="button">Pause</button>`;
      const stopBtn =
        a.managed && isActive
          ? `<button class="btn btn-xs btn-danger roster-stop" data-id="${escapeHtml(a.id)}" type="button">Stop</button>`
          : "";
      const logsBtn = a.managed
        ? `<button class="btn btn-xs btn-ghost roster-logs" data-id="${escapeHtml(a.id)}" type="button">Logs</button>`
        : "";
      const relaunchBtn = `<button class="btn btn-xs btn-accent-outline roster-relaunch" data-id="${escapeHtml(a.id)}" type="button">Relaunch</button>`;
      const retryNote = a.retry_attempt > 0 ? ` · R${a.retry_attempt}/${a.max_retries || 0}` : "";
      const fallbackNote = a.primary_model && a.model && a.primary_model !== a.model ? " · fallback" : "";
      const subReason = a.wait_reason || (a.rate_limited ? a.last_error : "");
      const subLine = subReason
        ? `<div class="card-subreason">${escapeHtml(subReason.slice(0, 96))}</div>`
        : "";
      const clockCls = isActive ? "elapsed-clock live" : "elapsed-clock";
      return `
        <div class="agent-card ${escapeHtml(cardCls)}" data-agent-id="${escapeHtml(a.id)}" data-started-at="${a.started_at || ""}" data-cooldown-until="${a.cooldown_until || ""}">
          <div class="card-header">
            <span class="agent-id">${escapeHtml(a.id)}</span>
            <span class="status-badge ${badgeCls}">${escapeHtml(badgeLabel)}</span>
          </div>
          <div class="card-meta">
            <span>${escapeHtml((a.model || a.role || "external").split("/").slice(-1)[0])}${escapeHtml(retryNote)}${escapeHtml(fallbackNote)}</span>
            <span>${a.pid ? `pid ${a.pid} · ` : ""}<span class="${clockCls}">${formatDuration(a.elapsed_s)}</span></span>
          </div>
          ${subLine}
          <div class="card-stats">
            <span>L:${a.leases || 0}</span>
            <span>R:${a.readers || 0}</span>
            <span>I:${a.invalidations || 0}</span>
            <span>429:${a.rate_limit_hits || 0}</span>
            <span>MSG:${a.msgs || 0}</span>
          </div>
          <div class="card-actions">
            ${pauseBtn}
            ${logsBtn}
            ${stopBtn}
            ${relaunchBtn}
            <button class="btn btn-xs btn-ghost roster-inspect" data-id="${escapeHtml(a.id)}" type="button">Inspect</button>
          </div>
        </div>
      `;
    })
    .join("");
}

function renderPeerDialogues() {
  if (!dom.commsThreads) return;
  const pairFilter = dom.commsPairFilter?.value || "ALL";
  const filtered = liveEvents.filter((ev) => {
    if (pairFilter === "ALL") return true;
    const aid = ev?.payload?.agent_id || "";
    const tgt = ev?.payload?.target || "";
    return aid === pairFilter || tgt === pairFilter;
  });

  if (dom.commsThreadCount) {
    dom.commsThreadCount.textContent = `${filtered.length} message${filtered.length === 1 ? "" : "s"}`;
  }
  if (dom.commsStatsPill) {
    dom.commsStatsPill.textContent = `${liveEvents.length} msgs`;
  }

  if (filtered.length === 0) {
    dom.commsThreads.innerHTML =
      '<div class="empty-note">No peer-to-peer messages captured yet. Launch agents or click Simulate.</div>';
    return;
  }

  dom.commsThreads.innerHTML = filtered
    .slice(-100)
    .reverse()
    .map((ev) => {
      const type = (ev.type || "EVENT").toUpperCase();
      const p = ev.payload || {};
      const sender = p.agent_id || "bus";
      const receiver = p.target ? p.target : type === "GUIDANCE" ? "All Peers (Broadcast)" : p.file || p.rel_path || "MESI Bus";

      let body = "";
      if (type === "GUIDANCE") {
        body = `<div>${escapeHtml(p.msg || "")}</div>`;
        if (p.fact_key) {
          body += `<div class="diff-preview"><span class="diff-added">WAL [${escapeHtml(p.fact_key)}]: ${escapeHtml(p.fact_val || "")}</span></div>`;
        }
      } else if (type === "INTENT") {
        body = `<div>Claimed lease on <strong>${escapeHtml(p.file || "")}:${escapeHtml(p.symbol || "")}</strong></div><div class="muted">${escapeHtml(p.plan || "")}</div>`;
      } else if (type === "AST_SIG_CHANGED") {
        body = `
          <div>Signature change in <strong>${escapeHtml(p.rel_path || "")}:${escapeHtml(p.symbol || "")}</strong></div>
          <div class="diff-preview">
            <span class="diff-removed">- ${escapeHtml(p.old_sig || "(none)")}</span>
            <span class="diff-added">+ ${escapeHtml(p.new_sig || "")}</span>
          </div>
        `;
      } else if (type === "TOMBSTONE") {
        body = `<div>${escapeHtml(p.summary || "")}</div><div class="diff-preview"><span class="diff-removed">${escapeHtml(p.error_sig || "")}</span></div>`;
      } else if (type === "CONTEXT") {
        body = `<div>Sliced CPG query <strong>${escapeHtml(p.query || "")}</strong></div><div class="muted">${escapeHtml(p.tokens_used || 0)} tok used · ${escapeHtml(p.tokens_saved_est || 0)} tok saved</div>`;
      } else if (type === "HANDOFF") {
        body = `<div><strong>Handoff:</strong> ${escapeHtml(p.summary || "")}</div><div class="muted">Next: ${escapeHtml(p.next_step || "")}</div>`;
      } else if (type === "AGENT_RATE_LIMITED") {
        body = `<div>HTTP 429 on <strong>${escapeHtml(p.model || p.provider || "")}</strong> (hits=${escapeHtml(p.hits || 1)})</div><div class="muted">${escapeHtml(p.reason || "")}</div>`;
      } else if (type === "AGENT_COOLDOWN") {
        body = `<div>Cooldown <strong>${escapeHtml(p.cooldown_secs || "")}s</strong> before retry ${escapeHtml(p.retry_attempt || 1)}/${escapeHtml(p.max_retries || 1)}</div><div class="muted">next: ${escapeHtml(p.next_model || "")}</div>`;
      } else if (type === "AGENT_RETRYING") {
        body = `<div>Resuming retry ${escapeHtml(p.retry_attempt || 1)}/${escapeHtml(p.max_retries || 1)} (${escapeHtml(p.model || "")})</div>`;
      } else if (type === "AGENT_QUEUED") {
        body = `<div>Queued on <strong>${escapeHtml(p.provider || "")}</strong> (${escapeHtml(p.reason || "")})</div>`;
      } else {
        body = `<div class="muted">${escapeHtml(JSON.stringify(p))}</div>`;
      }

      return `
        <div class="comms-thread ${escapeHtml(type)}">
          <div class="thread-header">
            <span class="thread-route">
              <span>${escapeHtml(sender)}</span>
              <span class="thread-arrow">&#8594;</span>
              <span class="thread-target">${escapeHtml(receiver)}</span>
            </span>
            <span class="thread-type">${escapeHtml(type)}</span>
          </div>
          <div class="thread-body">${body}</div>
        </div>
      `;
    })
    .join("");
}

const RATE_LIMIT_EVENT_TYPES = new Set([
  "AGENT_RATE_LIMITED",
  "AGENT_COOLDOWN",
  "AGENT_RETRYING",
  "AGENT_QUEUED",
]);

function renderFeed() {
  if (!dom.feed) return;
  const filtered = liveEvents.filter((ev) => {
    const type = (ev.type || "").toUpperCase();
    const agent = ev.payload?.agent_id || "";
    const typeMatch =
      activeTypeFilter === "ALL" ||
      (activeTypeFilter === "RATE_LIMIT" ? RATE_LIMIT_EVENT_TYPES.has(type) : type === activeTypeFilter);
    const agentMatch = activeAgentFilter === "ALL" || agent === activeAgentFilter;
    return typeMatch && agentMatch;
  });

  if (dom.railCount) {
    dom.railCount.textContent = `${filtered.length} event${filtered.length === 1 ? "" : "s"}`;
  }
  if (filtered.length === 0) {
    dom.feed.innerHTML = '<div class="empty-note">Waiting for bus signals...</div>';
    return;
  }

  dom.feed.innerHTML = filtered
    .slice(-80)
    .reverse()
    .map((ev) => {
      const type = (ev.type || "EVENT").toUpperCase();
      const p = ev.payload || {};
      const agent = p.agent_id || "bus";
      let body = "";
      if (type === "AST_SIG_CHANGED") {
        body = `<strong>${escapeHtml(p.rel_path || "")}:${escapeHtml(p.symbol || "")}</strong>
          <div class="diff-preview"><span class="diff-removed">- ${escapeHtml(p.old_sig || "(none)")}</span><span class="diff-added">+ ${escapeHtml(p.new_sig || "")}</span></div>`;
      } else if (type === "INTENT") {
        body = `<strong>${escapeHtml(p.file || "")}:${escapeHtml(p.symbol || "")}</strong><div>${escapeHtml(p.plan || "")}</div>`;
      } else if (type === "GUIDANCE") {
        body = `${p.target ? `<span class="muted">to ${escapeHtml(p.target)}:</span> ` : ""}${escapeHtml(p.msg || "")}`;
      } else if (type === "CONTEXT") {
        body = `<strong>${escapeHtml(p.query || "graph slice")}</strong><div>${escapeHtml(p.tokens_used || 0)} tok used (${escapeHtml(p.tokens_saved_est || 0)} saved)</div>`;
      } else if (type === "HANDOFF") {
        body = `<div>${escapeHtml(p.summary || "")}</div><div class="muted">next: ${escapeHtml(p.next_step || "")}</div>`;
      } else if (type === "TOMBSTONE") {
        body = `<div>${escapeHtml(p.summary || "")}</div><div class="diff-removed">${escapeHtml(p.error_sig || "")}</div>`;
      } else {
        body = escapeHtml(JSON.stringify(p));
      }
      return `
        <div class="feed-item ${escapeHtml(type)}">
          <div class="feed-meta">
            <span class="feed-type">${escapeHtml(type)}</span>
            <span class="feed-agent">${escapeHtml(agent)}</span>
          </div>
          <div class="feed-body">${body}</div>
        </div>
      `;
    })
    .join("");
}

function renderLeasesAndVault() {
  const leases = currentSnapshot.leases || [];
  const readers = currentSnapshot.readers || {};
  const invalidations = currentSnapshot.invalidations || {};
  const elapsed = Date.now() - leaseSnapshotMs;

  if (dom.leaseCount) {
    dom.leaseCount.textContent = `${leases.length} lease${leases.length === 1 ? "" : "s"}`;
  }
  if (dom.leaseList) {
    if (leases.length === 0) {
      dom.leaseList.innerHTML = '<div class="empty-note">No active exclusive write leases.</div>';
    } else {
      dom.leaseList.innerHTML = leases
        .map((l) => {
          const rem = Math.max(0, (l.pttl_ms || 0) - elapsed);
          const pct = Math.max(0, Math.min(100, (rem / 30000) * 100));
          return `
            <div class="lease-row">
              <div class="lease-top">
                <span><strong>${escapeHtml(l.file)}</strong>:${escapeHtml(l.symbol)}</span>
                <span>${escapeHtml(l.holder)} · ${(rem / 1000).toFixed(1)}s</span>
              </div>
              <div class="ttl-progress"><div class="ttl-fill" style="width:${pct.toFixed(1)}%"></div></div>
            </div>
          `;
        })
        .join("");
    }
  }

  if (dom.cacheMatrix) {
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
      dom.cacheMatrix.innerHTML = '<div class="empty-note">No file cache-lines tracked yet.</div>';
    } else {
      let html = "<table><thead><tr><th>FILE</th><th>MESI</th><th>OWNER / READERS</th></tr></thead><tbody>";
      for (const row of fileRows.values()) {
        const info = row.invs.length
          ? `${row.invs.length} invalidation(s)`
          : `owner=${escapeHtml(row.owner)} · readers=[${escapeHtml(row.readers.join(", "))}]`;
        html += `<tr><td>${escapeHtml(row.file)}</td><td><span class="mesi-pill ${row.state}">${row.state}</span></td><td>${info}</td></tr>`;
      }
      dom.cacheMatrix.innerHTML = `${html}</tbody></table>`;
    }
  }

  if (dom.walTableBody) {
    const facts = currentSnapshot.wal_facts || [];
    dom.walTableBody.innerHTML =
      facts.length === 0
        ? '<tr><td colspan="3" class="empty-note">No WAL invariants recorded.</td></tr>'
        : facts
            .map(
              (f) =>
                `<tr><td>${escapeHtml(f.k)}</td><td>${escapeHtml(f.v)}</td><td>${escapeHtml(f.author || "—")}</td></tr>`,
            )
            .join("");
  }

  if (dom.tombstoneCards) {
    const tombs = currentSnapshot.tombstones || [];
    dom.tombstoneCards.innerHTML =
      tombs.length === 0
        ? '<div class="empty-note">No failure tombstones recorded.</div>'
        : tombs
            .map(
              (t) => `
                <div class="tombstone-card">
                  <div class="summary">${escapeHtml(t.summary)}</div>
                  <div class="error-sig">${escapeHtml(t.error_sig)}</div>
                </div>
              `,
            )
            .join("");
  }
}

function updateSparkline() {
  const now = Date.now();
  eventTimestamps = eventTimestamps.filter((t) => now - t <= 60000);
  if (dom.eventsPerMin) dom.eventsPerMin.textContent = String(eventTimestamps.length);
  if (!dom.eventsSparkline) return;
  const ctx = dom.eventsSparkline.getContext("2d");
  const w = dom.eventsSparkline.width;
  const h = dom.eventsSparkline.height;
  ctx.clearRect(0, 0, w, h);

  const buckets = new Array(12).fill(0);
  for (const t of eventTimestamps) {
    const idx = Math.min(11, Math.max(0, 11 - Math.floor((now - t) / 5000)));
    buckets[idx] += 1;
  }
  const maxVal = Math.max(1, ...buckets);
  ctx.strokeStyle = "#38bdf8";
  ctx.lineWidth = 1.6;
  ctx.beginPath();
  buckets.forEach((val, idx) => {
    const x = (idx / 11) * (w - 4) + 2;
    const y = h - 3 - (val / maxVal) * (h - 6);
    if (idx === 0) ctx.moveTo(x, y);
    else ctx.lineTo(x, y);
  });
  ctx.stroke();
}

function formatTokens(n) {
  const num = Number(n || 0);
  if (num >= 1000000) return `${(num / 1000000).toFixed(1)}M`;
  if (num >= 1000) return `${(num / 1000).toFixed(1)}k`;
  return String(num);
}

async function refreshGraphOverlay(repoDir = "") {
  try {
    const params = repoDir ? { repo_dir: repoDir } : null;
    const g = await apiGet("/api/graph", params);
    if (busCanvas) busCanvas.setGraphData(g);
  } catch {
    // Non-fatal while repo not yet indexed
  }
}

function renderSnapshot(data) {
  currentSnapshot = data || currentSnapshot;
  leaseSnapshotMs = Date.now();

  if (dom.activeAgents) dom.activeAgents.textContent = String((currentSnapshot.agents || []).length);
  if (dom.symbolCounter) dom.symbolCounter.textContent = `${currentSnapshot.symbol_count || 0} SYMBOLS`;

  const tel = currentSnapshot.telemetry || {};
  if (dom.roiPreempted) dom.roiPreempted.textContent = String(tel.conflicts_preempted || 0);
  if (dom.roiBlast) dom.roiBlast.textContent = String(tel.blast_invalidations || 0);
  if (dom.roiTokensSaved) dom.roiTokensSaved.textContent = formatTokens(tel.tokens_saved_est || 0);

  const gnCount = Number(tel.graph_nodes || 0);
  if (gnCount !== lastGraphNodeCount) {
    lastGraphNodeCount = gnCount;
    refreshGraphOverlay(dom.repoDirInput?.value.trim() || "");
  }

  const agentIds = new Set((currentSnapshot.agents || []).map((a) => a.id));
  for (const m of currentSnapshot.managed_agents || []) agentIds.add(m.id);
  for (const ev of liveEvents) {
    if (ev?.payload?.agent_id) agentIds.add(ev.payload.agent_id);
  }
  const sortedIds = Array.from(agentIds).sort();

  for (const [sel, fallback] of [
    [dom.agentFilter, "ALL AGENTS"],
    [dom.commsPairFilter, "All Agents & Peers"],
    [dom.guideTarget, "All Running Agents"],
  ]) {
    if (!sel) continue;
    const prev = sel.value || "ALL";
    sel.innerHTML = `<option value="ALL">${fallback}</option>`;
    for (const id of sortedIds) {
      const opt = document.createElement("option");
      opt.value = id;
      opt.textContent = id;
      sel.appendChild(opt);
    }
    sel.value = agentIds.has(prev) ? prev : "ALL";
  }
  activeAgentFilter = dom.agentFilter?.value || "ALL";

  renderWatcherAndRepo(currentSnapshot);
  renderFleetRoster(currentSnapshot);
  renderLeasesAndVault();
  renderPeerDialogues();
  renderFeed();
  if (busCanvas) busCanvas.updateState(currentSnapshot);
  if (seqRenderer) seqRenderer.update(currentSnapshot.agents || [], liveEvents);
}

function pushEventHandler(ev) {
  liveEvents.push(ev);
  if (liveEvents.length > 200) liveEvents = liveEvents.slice(-200);
  eventTimestamps.push(Date.now());
  updateSparkline();
  renderPeerDialogues();
  renderFeed();
  if (busCanvas) {
    busCanvas.updateState({ ...currentSnapshot, events: liveEvents });
    busCanvas.triggerPulse(ev);
  }
  if (seqRenderer) {
    seqRenderer.update(currentSnapshot.agents || [], liveEvents);
  }
}

function syncDrawerBackdrop() {
  const isCompact = window.innerWidth < 1280;
  const anyDrawerOpen =
    Boolean(dom.fleetSidebar?.classList.contains("sidebar-open")) ||
    Boolean(dom.scopeRail?.classList.contains("rail-open"));
  if (dom.drawerBackdrop) {
    dom.drawerBackdrop.hidden = !(isCompact && anyDrawerOpen);
  }
}

function closeMobileDrawers() {
  dom.fleetSidebar?.classList.remove("sidebar-open");
  dom.scopeRail?.classList.remove("rail-open");
  dom.btnToggleFleet?.setAttribute("aria-expanded", "false");
  dom.btnMobileFleet?.setAttribute("aria-expanded", "false");
  dom.btnToggleRail?.setAttribute("aria-expanded", "false");
  dom.btnMobileRail?.setAttribute("aria-expanded", "false");
  syncDrawerBackdrop();
}

function toggleFleetPane(forceState) {
  if (window.innerWidth >= 1280 && dom.appRoot) {
    const collapsed =
      typeof forceState === "boolean"
        ? !forceState
        : !dom.appRoot.classList.contains("fleet-collapsed");
    dom.appRoot.classList.toggle("fleet-collapsed", collapsed);
    dom.btnToggleFleet?.setAttribute("aria-expanded", String(!collapsed));
    dom.btnToggleFleet?.classList.toggle("active", !collapsed);
    requestAnimationFrame(() => {
      busCanvas?.resize();
      seqRenderer?.resize?.();
    });
    return;
  }
  const open =
    typeof forceState === "boolean"
      ? forceState
      : !dom.fleetSidebar?.classList.contains("sidebar-open");
  if (open) {
    dom.scopeRail?.classList.remove("rail-open");
    dom.btnToggleRail?.setAttribute("aria-expanded", "false");
    dom.btnMobileRail?.setAttribute("aria-expanded", "false");
  }
  dom.fleetSidebar?.classList.toggle("sidebar-open", open);
  dom.btnToggleFleet?.setAttribute("aria-expanded", String(open));
  dom.btnMobileFleet?.setAttribute("aria-expanded", String(open));
  syncDrawerBackdrop();
}

function toggleRailPane(forceState) {
  if (window.innerWidth >= 1280 && dom.appRoot) {
    const collapsed =
      typeof forceState === "boolean"
        ? !forceState
        : !dom.appRoot.classList.contains("rail-collapsed");
    dom.appRoot.classList.toggle("rail-collapsed", collapsed);
    dom.btnToggleRail?.setAttribute("aria-expanded", String(!collapsed));
    dom.btnToggleRail?.classList.toggle("active", !collapsed);
    requestAnimationFrame(() => {
      busCanvas?.resize();
      seqRenderer?.resize?.();
    });
    return;
  }
  const open =
    typeof forceState === "boolean"
      ? forceState
      : !dom.scopeRail?.classList.contains("rail-open");
  if (open) {
    dom.fleetSidebar?.classList.remove("sidebar-open");
    dom.btnToggleFleet?.setAttribute("aria-expanded", "false");
    dom.btnMobileFleet?.setAttribute("aria-expanded", "false");
  }
  dom.scopeRail?.classList.toggle("rail-open", open);
  dom.btnToggleRail?.setAttribute("aria-expanded", String(open));
  dom.btnMobileRail?.setAttribute("aria-expanded", String(open));
  syncDrawerBackdrop();
}

function showInspector(item) {
  if (!dom.inspector || !dom.inspectorBody || !item) return;
  if (window.innerWidth < 1280) {
    toggleRailPane(true);
  } else if (dom.appRoot?.classList.contains("rail-collapsed")) {
    toggleRailPane(true);
  }
  dom.inspector.classList.add("open");
  if (dom.inspectorTitle) {
    dom.inspectorTitle.textContent =
      item.kind === "agent"
        ? `Agent // ${item.id}`
        : item.kind === "edge"
          ? `Comms // ${item.from} -> ${item.to}`
          : item.kind === "message"
            ? "Message Detail"
            : `File // ${item.id}`;
  }

  if (item.kind === "agent") {
    const mgr = (currentSnapshot.managed_agents || []).find((m) => m.id === item.id);
    const recentMsgs = liveEvents.filter(
      (ev) => ev?.payload?.agent_id === item.id || ev?.payload?.target === item.id,
    );
    dom.inspectorBody.innerHTML = `
      <div class="insp-row"><span class="insp-k">Agent ID</span><span class="insp-v">${escapeHtml(item.id)}</span></div>
      <div class="insp-row"><span class="insp-k">MESI State</span><span class="insp-v"><span class="mesi-pill ${escapeHtml(item.mesi || "S")}">${escapeHtml(item.mesi || "S")}</span></span></div>
      <div class="insp-row"><span class="insp-k">Runtime</span><span class="insp-v">${escapeHtml(mgr ? `${mgr.status} (pid ${mgr.pid || "-"})` : "external peer")}</span></div>
      ${mgr ? `<div class="insp-row"><span class="insp-k">Retries / 429s</span><span class="insp-v">${mgr.retry_attempt || 0}/${mgr.max_retries || 0} retries · ${mgr.rate_limit_hits || 0}× HTTP 429</span></div>` : ""}
      ${mgr?.session_id ? `<div class="insp-row"><span class="insp-k">Session ID</span><span class="insp-v">${escapeHtml(mgr.session_id)}</span></div>` : ""}
      ${mgr?.wait_reason ? `<div class="insp-row"><span class="insp-k">Gate / Reason</span><span class="insp-v">${escapeHtml(mgr.wait_reason)}</span></div>` : ""}
      <div class="insp-actions">
        ${mgr ? `<button class="btn btn-xs btn-ghost insp-logs" data-id="${escapeHtml(item.id)}" type="button">View Console</button>` : ""}
        ${mgr && ["running", "queued", "cooling_down", "retrying"].includes(mgr.status) ? `<button class="btn btn-xs btn-danger insp-stop" data-id="${escapeHtml(item.id)}" type="button">Stop Agent</button>` : ""}
      </div>
      <div class="section-title" style="margin-top:8px">Recent Comms (${recentMsgs.length})</div>
      <pre class="diff-preview">${escapeHtml(JSON.stringify(recentMsgs.slice(-8), null, 2))}</pre>
      <div class="section-title">State Snapshot</div>
      <pre class="diff-preview">${escapeHtml(JSON.stringify(item.data, null, 2))}</pre>
    `;
    return;
  }

  dom.inspectorBody.innerHTML = `
    <div class="insp-row"><span class="insp-k">Kind</span><span class="insp-v">${escapeHtml(item.kind)}</span></div>
    <div class="insp-row"><span class="insp-k">ID</span><span class="insp-v">${escapeHtml(item.id || "")}</span></div>
    <pre class="diff-preview">${escapeHtml(JSON.stringify(item.data || item, null, 2))}</pre>
  `;
}

function switchTab(tabName) {
  activeTab = tabName;
  dom.viewTabs.forEach((b) => b.classList.toggle("active", b.dataset.tab === tabName));
  if (dom.tabGraph) dom.tabGraph.hidden = tabName !== "graph";
  if (dom.tabComms) dom.tabComms.hidden = tabName !== "comms";
  if (dom.tabLogs) dom.tabLogs.hidden = tabName !== "logs";
  if (dom.tabVault) dom.tabVault.hidden = tabName !== "vault";

  if (tabName === "graph" && busCanvas) busCanvas.resize();
  if (tabName === "comms" && seqRenderer) {
    seqRenderer.update(
      currentSnapshot.agents || [],
      liveEvents,
      dom.commsPairFilter?.value || "ALL",
    );
    if (typeof seqRenderer.resize === "function") seqRenderer.resize();
  }
  if (tabName === "logs" && selectedLogAgent) {
    pollAgentLogs(selectedLogAgent);
  }
}

async function pollAgentLogs(agentId) {
  if (!agentId || !dom.logOutput) return;
  try {
    const res = await apiGet(`/api/agents/${encodeURIComponent(agentId)}/logs`, { tail: 350 });
    if (!res.lines || res.lines.length === 0) {
      dom.logOutput.textContent = `[${agentId}] Waiting for process output (${res.status})...`;
    } else {
      dom.logOutput.innerHTML = res.lines
        .map((ln) => {
          const cls = /error|traceback|exception|failed/i.test(ln)
            ? "log-line-err"
            : /mesi-bus|tool|write_file|bus_guide|bus_intent/i.test(ln)
              ? "log-line-tool"
              : "";
          return `<div class="${cls}">${escapeHtml(ln)}</div>`;
        })
        .join("");
    }
    if (autoScrollLogs) {
      dom.logOutput.scrollTop = dom.logOutput.scrollHeight;
    }
  } catch (err) {
    dom.logOutput.textContent = `Could not load logs for ${agentId}: ${err.message}`;
  }
}

function openLogsForAgent(agentId) {
  selectedLogAgent = agentId;
  if (dom.logAgentSelect) dom.logAgentSelect.value = agentId;
  if (window.innerWidth < 1280) closeMobileDrawers();
  switchTab("logs");
  pollAgentLogs(agentId);
  if (logPollHandle) clearInterval(logPollHandle);
  logPollHandle = setInterval(() => {
    if (activeTab === "logs" && selectedLogAgent) {
      pollAgentLogs(selectedLogAgent);
    }
  }, 1300);
}

function connectWS() {
  // Single tracked WebSocket lifecycle: never open a duplicate socket.
  if (ws && (ws.readyState === WebSocket.OPEN || ws.readyState === WebSocket.CONNECTING)) {
    return;
  }
  if (wsReconnectTimer) {
    clearTimeout(wsReconnectTimer);
    wsReconnectTimer = null;
  }
  if (ws) {
    try {
      ws.close();
    } catch {
      /* ignore */
    }
    ws = null;
  }

  const proto = location.protocol === "https:" ? "wss:" : "ws:";
  const socket = new WebSocket(`${proto}//${location.host}/ws/live`);
  ws = socket;

  ws.onopen = () => {
    reconnectDelay = 800;
    if (dom.wsStatus) {
      dom.wsStatus.textContent = "LIVE";
      dom.wsStatus.className = "pill pill-ok";
    }
    // Flush paused-stream event buffer on resume/reconnect
    flushEventBuffer();
  };

  ws.onmessage = (ev) => {
    let msg;
    try {
      msg = JSON.parse(ev.data);
    } catch {
      return;
    }
    try {
      if (paused) {
        // Buffer live events while paused; flush on resume
        eventBuffer.push(msg);
        return;
      }
      if (msg.type === "SNAPSHOT" && msg.data) {
        liveEvents = (msg.data.events || []).slice();
        renderSnapshot(msg.data);
      } else if (msg.type === "BUS_EVENT") {
        const e = msg.event || msg.data;
        if (e) pushEventHandler(e);
      } else if (msg.type === "STATE_UPDATE" && msg.data) {
        renderSnapshot(msg.data);
      }
    } catch (err) {
      // Render guard: a bad message must not kill the WS pipeline
      setFeedback(`Bus message render error: ${err.message}`, "err");
    }
  };

  ws.onclose = () => {
    if (ws === socket) ws = null;
    if (dom.wsStatus) {
      dom.wsStatus.textContent = "RECONNECTING";
      dom.wsStatus.className = "pill pill-warn";
    }
    // Clean exponential-backoff reconnect (single timer)
    if (wsReconnectTimer) clearTimeout(wsReconnectTimer);
    wsReconnectTimer = setTimeout(() => {
      wsReconnectTimer = null;
      connectWS();
    }, reconnectDelay);
    reconnectDelay = Math.min(12000, Math.floor(reconnectDelay * 1.5));
  };

  ws.onerror = () => {
    // onclose drives reconnection; keep status visible
    if (dom.wsStatus) {
      dom.wsStatus.textContent = "RECONNECTING";
      dom.wsStatus.className = "pill pill-warn";
    }
  };
}

function flushEventBuffer() {
  if (paused || !eventBuffer.length) return;
  const buffered = eventBuffer.slice();
  eventBuffer = [];
  for (const msg of buffered) {
    try {
      if (msg.type === "SNAPSHOT" && msg.data) {
        liveEvents = (msg.data.events || []).slice();
        renderSnapshot(msg.data);
      } else if (msg.type === "BUS_EVENT") {
        const e = msg.event || msg.data;
        if (e) pushEventHandler(e);
      } else if (msg.type === "STATE_UPDATE" && msg.data) {
        renderSnapshot(msg.data);
      }
    } catch (err) {
      setFeedback(`Buffered event render error: ${err.message}`, "err");
    }
  }
}

function bindEvents() {
  dom.viewTabs.forEach((btn) => {
    btn.addEventListener("click", () => switchTab(btn.dataset.tab || "graph"));
  });

  dom.countDec?.addEventListener("click", () => setAgentCount((parseInt(dom.agentCountInput?.value || "3", 10) || 3) - 1));
  dom.countInc?.addEventListener("click", () => setAgentCount((parseInt(dom.agentCountInput?.value || "3", 10) || 3) + 1));
  dom.agentCountInput?.addEventListener("change", () => setAgentCount(dom.agentCountInput.value));
  dom.countChips.forEach((c) => c.addEventListener("click", () => setAgentCount(c.dataset.count)));

  dom.btnBrowseRepo?.addEventListener("click", openWorkspaceModal);
  dom.btnCheckRepo?.addEventListener("click", checkRepo);
  dom.repoDirInput?.addEventListener("keydown", (ev) => {
    if (ev.key === "Enter") {
      ev.preventDefault();
      checkRepo();
    }
  });
  dom.btnClearRecent?.addEventListener("click", clearRecentWorkspaces);
  dom.repoPresets?.addEventListener("click", (ev) => {
    const btn = ev.target.closest(".repo-preset");
    if (!btn || !dom.repoDirInput) return;
    dom.repoDirInput.value = btn.dataset.repo || "";
    checkRepo();
  });

  // Workspace Folder Picker Modal events
  dom.btnCloseWorkspaceModal?.addEventListener("click", closeWorkspaceModal);
  dom.btnCancelWorkspace?.addEventListener("click", closeWorkspaceModal);
  dom.workspaceModal?.addEventListener("click", (ev) => {
    if (ev.target === dom.workspaceModal) closeWorkspaceModal();
  });
  dom.btnDirUp?.addEventListener("click", () => {
    if (modalParentPath !== null) browseWorkspaceDir(modalParentPath);
  });
  dom.btnDirGo?.addEventListener("click", () => {
    browseWorkspaceDir(dom.workspacePathInput?.value.trim() || "");
  });
  dom.workspacePathInput?.addEventListener("keydown", (ev) => {
    if (ev.key === "Enter") {
      ev.preventDefault();
      browseWorkspaceDir(dom.workspacePathInput.value.trim());
    }
  });
  dom.workspaceQuickPlaces?.addEventListener("click", (ev) => {
    const btn = ev.target.closest(".dir-jump");
    if (btn) browseWorkspaceDir(btn.dataset.path || "");
  });
  dom.workspaceRoots?.addEventListener("click", (ev) => {
    const btn = ev.target.closest(".dir-jump");
    if (btn) browseWorkspaceDir(btn.dataset.path || "");
  });
  dom.workspaceDirList?.addEventListener("click", (ev) => {
    const row = ev.target.closest(".dir-row");
    if (row) updateModalSelection(row.dataset.path || "");
  });
  dom.workspaceDirList?.addEventListener("dblclick", (ev) => {
    const row = ev.target.closest(".dir-row");
    if (row && row.dataset.path) browseWorkspaceDir(row.dataset.path);
  });
  dom.btnConfirmWorkspace?.addEventListener("click", async () => {
    const chosen = (modalSelectedPath || modalCurrentPath || "").trim();
    if (chosen && dom.repoDirInput) {
      dom.repoDirInput.value = chosen;
      closeWorkspaceModal();
      await checkRepo();
    } else {
      closeWorkspaceModal();
    }
  });
  document.addEventListener("keydown", (ev) => {
    if (ev.key !== "Escape") return;
    if (dom.workspaceModal && !dom.workspaceModal.hidden) {
      closeWorkspaceModal();
      return;
    }
    if (dom.inspector && dom.inspector.classList.contains("open")) {
      dom.inspector.classList.remove("open");
      return;
    }
    if (dom.fleetSidebar?.classList.contains("sidebar-open") || dom.scopeRail?.classList.contains("rail-open")) {
      closeMobileDrawers();
      return;
    }
  });

  dom.modelSelect?.addEventListener("change", () => {
    const val = dom.modelSelect.value;
    dom.agentSlots?.querySelectorAll(".slot-model").forEach((sel) => {
      sel.value = val;
    });
  });

  dom.btnLaunchFleet?.addEventListener("click", async () => {
    const repo_dir = dom.repoDirInput?.value.trim() || "";
    if (!repo_dir) {
      setFeedback("Select a Target Workspace first (click Browse or paste a folder path).", "err");
      dom.repoDirInput?.focus();
      return;
    }
    const count = Math.max(1, Math.min(8, parseInt(dom.agentCountInput?.value || "3", 10) || 3));
    const model = dom.modelSelect?.value || configModels[0];
    const timeout_secs = parseInt(dom.timeoutInput?.value || "300", 10) || 300;
    const max_concurrent_per_provider = Math.max(1, Math.min(8, parseInt(dom.maxConcurrentInput?.value || "2", 10) || 2));
    const stagger_secs = Math.max(0, Math.min(60, parseFloat(dom.staggerInput?.value || "4") || 0));
    const max_retries = Math.max(0, Math.min(10, parseInt(dom.maxRetriesInput?.value || "3", 10) || 0));
    const base_cooldown_secs = Math.max(5, Math.min(300, parseFloat(dom.cooldownInput?.value || "30") || 30));
    const auto_fallback = Boolean(dom.autoFallbackCheck?.checked ?? true);
    const shared_goal = dom.sharedGoalInput?.value.trim() || "";
    const auto_setup_config = Boolean(dom.autoInitCheck?.checked);
    const restart_watcher = Boolean(dom.restartWatcherCheck?.checked);

    const agents = Array.from(dom.agentSlots?.querySelectorAll(".agent-slot") || []).map((card, i) => ({
      agent_id: card.querySelector(".slot-id")?.value.trim() || `agent-${i + 1}`,
      model: card.querySelector(".slot-model")?.value || model,
      role: card.querySelector(".slot-role")?.value.trim() || "",
      prompt: card.querySelector(".slot-prompt")?.value.trim() || "",
    }));

    dom.btnLaunchFleet.disabled = true;
    setFeedback(`Launching ${count} agent(s)...`);
    try {
      const res = await apiPost("/api/agents/launch", {
        repo_dir,
        count,
        model,
        timeout_secs,
        stagger_secs,
        max_concurrent_per_provider,
        max_retries,
        base_cooldown_secs,
        auto_fallback,
        shared_goal,
        auto_setup_config,
        restart_watcher,
        agents,
      });
      const okCount = (res.launched || []).length;
      const errTxt = res.errors && res.errors.length ? ` · Errors: ${res.errors.join("; ")}` : "";
      setFeedback(`Started ${okCount} agent(s): ${(res.launched || []).join(", ")}${errTxt}`, okCount > 0 ? "ok" : "err");
      const snap = await apiGet("/api/snapshot");
      renderSnapshot(snap);
    } catch (err) {
      setFeedback(`Launch failed: ${err.message}`, "err");
    } finally {
      dom.btnLaunchFleet.disabled = false;
    }
  });

  // Event delegation on Fleet Roster cards
  dom.fleetRoster?.addEventListener("click", async (ev) => {
    const logsBtn = ev.target.closest(".roster-logs");
    if (logsBtn) {
      openLogsForAgent(logsBtn.dataset.id || "");
      return;
    }
    const pauseBtn = ev.target.closest(".roster-pause");
    if (pauseBtn) {
      const aid = pauseBtn.dataset.id || "";
      pauseBtn.disabled = true;
      try {
        await apiPost(`/api/agents/${encodeURIComponent(aid)}/pause`);
        const snap = await apiGet("/api/snapshot");
        renderSnapshot(snap);
      } catch (err) {
        setFeedback(`Pause failed: ${err.message}`, "err");
      }
      return;
    }
    const resumeBtn = ev.target.closest(".roster-resume");
    if (resumeBtn) {
      const aid = resumeBtn.dataset.id || "";
      resumeBtn.disabled = true;
      try {
        await apiPost(`/api/agents/${encodeURIComponent(aid)}/resume`);
        const snap = await apiGet("/api/snapshot");
        renderSnapshot(snap);
      } catch (err) {
        setFeedback(`Resume failed: ${err.message}`, "err");
      }
      return;
    }
    const stopBtn = ev.target.closest(".roster-stop");
    if (stopBtn) {
      const aid = stopBtn.dataset.id || "";
      stopBtn.disabled = true;
      try {
        await apiPost(`/api/agents/${encodeURIComponent(aid)}/stop`);
        const snap = await apiGet("/api/snapshot");
        renderSnapshot(snap);
      } catch (err) {
        setFeedback(`Stop failed: ${err.message}`, "err");
      }
      return;
    }
    const relaunchBtn = ev.target.closest(".roster-relaunch");
    if (relaunchBtn) {
      const aid = relaunchBtn.dataset.id || "";
      const prev = (currentSnapshot.managed_agents || []).find((m) => m.id === aid);
      try {
        await apiPost("/api/agents/launch", {
          repo_dir: prev?.repo_dir || dom.repoDirInput?.value.trim() || "",
          count: 1,
          model: prev?.model || dom.modelSelect?.value || configModels[0],
          timeout_secs: prev?.timeout_secs || parseInt(dom.timeoutInput?.value || "300", 10) || 300,
          stagger_secs: Math.max(0, Math.min(60, parseFloat(dom.staggerInput?.value || "4") || 0)),
          max_concurrent_per_provider: Math.max(1, Math.min(8, parseInt(dom.maxConcurrentInput?.value || "2", 10) || 2)),
          max_retries: Math.max(0, Math.min(10, parseInt(dom.maxRetriesInput?.value || "3", 10) || 0)),
          base_cooldown_secs: Math.max(5, Math.min(300, parseFloat(dom.cooldownInput?.value || "30") || 30)),
          auto_fallback: Boolean(dom.autoFallbackCheck?.checked ?? true),
          shared_goal: dom.sharedGoalInput?.value.trim() || "",
          auto_setup_config: Boolean(dom.autoInitCheck?.checked),
          restart_watcher: false,
          agents: [
            {
              agent_id: aid,
              model: prev?.model || dom.modelSelect?.value || configModels[0],
              role: prev?.role || "",
              prompt: prev?.prompt || "",
            },
          ],
        });
        const snap = await apiGet("/api/snapshot");
        renderSnapshot(snap);
      } catch (err) {
        setFeedback(`Relaunch failed: ${err.message}`, "err");
      }
      return;
    }
    const inspBtn = ev.target.closest(".roster-inspect");
    if (inspBtn) {
      const aid = inspBtn.dataset.id || "";
      const ag = (currentSnapshot.agents || []).find((a) => a.id === aid) || { id: aid };
      showInspector({ kind: "agent", id: aid, mesi: ag.state === "exclusive" ? "E" : "S", data: ag });
    }
  });

  // Inspector action delegation
  dom.inspectorBody?.addEventListener("click", async (ev) => {
    const logsBtn = ev.target.closest(".insp-logs");
    if (logsBtn) openLogsForAgent(logsBtn.dataset.id || "");
    const stopBtn = ev.target.closest(".insp-stop");
    if (stopBtn) {
      await apiPost(`/api/agents/${encodeURIComponent(stopBtn.dataset.id || "")}/stop`);
      const snap = await apiGet("/api/snapshot");
      renderSnapshot(snap);
    }
  });

  dom.btnStopAll?.addEventListener("click", async () => {
    try {
      const res = await apiPost("/api/agents/stop-all");
      setFeedback(`Stopped ${(res.stopped || []).length} running agent(s).`, "ok");
      const snap = await apiGet("/api/snapshot");
      renderSnapshot(snap);
    } catch (err) {
      setFeedback(`Stop All error: ${err.message}`, "err");
    }
  });

  dom.btnRestartWatcher?.addEventListener("click", async () => {
    const chosen = dom.repoDirInput?.value.trim() || currentSnapshot?.watcher?.repo_dir || "";
    if (!chosen) {
      setFeedback("Select a Target Workspace first (click Browse) before syncing watcher.", "err");
      return;
    }
    try {
      const res = await apiPost("/api/watcher/restart", {
        repo_dir: chosen,
      });
      setFeedback(`AST Watcher synced on ${res.repo_dir} (pid ${res.pid})`, "ok");
      const snap = await apiGet("/api/snapshot");
      renderSnapshot(snap);
    } catch (err) {
      setFeedback(`Watcher error: ${err.message}`, "err");
    }
  });

  dom.btnSimulate?.addEventListener("click", async () => {
    await apiPost("/api/simulate");
  });

  dom.btnResetBus?.addEventListener("click", async () => {
    try {
      await apiPost("/api/bus/reset", { keep_symbols: true, clear_roster: true });
      liveEvents = [];
      eventTimestamps = [];
      updateSparkline();
      const snap = await apiGet("/api/snapshot");
      renderSnapshot(snap);
      setFeedback("Bus events, leases, and WAL facts cleared (symbols preserved).", "ok");
    } catch (err) {
      setFeedback(`Reset failed: ${err.message}`, "err");
    }
  });

  dom.btnPause?.addEventListener("click", () => {
    paused = !paused;
    dom.btnPause.textContent = paused ? "Resume" : "Pause";
    dom.btnPause.classList.toggle("active", paused);
    // Flush paused-stream event buffer on resume
    if (!paused) flushEventBuffer();
  });

  dom.btnClear?.addEventListener("click", () => {
    liveEvents = [];
    eventTimestamps = [];
    updateSparkline();
    renderPeerDialogues();
    renderFeed();
  });

  dom.toggleShowGraph?.addEventListener("click", () => {
    showGraph = !showGraph;
    dom.toggleShowGraph.textContent = showGraph ? "Graph: ON" : "Graph: OFF";
    dom.toggleShowGraph.classList.toggle("active", showGraph);
    if (busCanvas) busCanvas.setShowGraph(showGraph);
  });

  dom.btnSendGuide?.addEventListener("click", async () => {
    const msg = dom.guideMsgInput?.value.trim() || "";
    if (!msg) return;
    const target = dom.guideTarget?.value || "ALL";
    const fact_key = dom.guideFactKey?.value.trim() || "";
    const fact_val = dom.guideFactVal?.value.trim() || "";
    dom.btnSendGuide.disabled = true;
    try {
      await apiPost("/api/guide", { msg, target, fact_key, fact_val });
      if (dom.guideMsgInput) dom.guideMsgInput.value = "";
      if (dom.guideFactKey) dom.guideFactKey.value = "";
      if (dom.guideFactVal) dom.guideFactVal.value = "";
      setFeedback(`Injected guidance (${target}).`, "ok");
    } catch (err) {
      setFeedback(`Guidance inject failed: ${err.message}`, "err");
    } finally {
      dom.btnSendGuide.disabled = false;
    }
  });
  dom.guideMsgInput?.addEventListener("keydown", (ev) => {
    if (ev.key === "Enter") {
      ev.preventDefault();
      dom.btnSendGuide?.click();
    }
  });

  dom.toggleShowFiles?.addEventListener("click", () => {
    showFiles = !showFiles;
    dom.toggleShowFiles.textContent = showFiles ? "Files: ON" : "Files: OFF";
    dom.toggleShowFiles.classList.toggle("active", showFiles);
    if (busCanvas) busCanvas.setShowFiles(showFiles);
  });

  dom.commsPairFilter?.addEventListener("change", () => {
    renderPeerDialogues();
    if (seqRenderer) {
      seqRenderer.update(
        currentSnapshot.agents || [],
        liveEvents,
        dom.commsPairFilter?.value || "ALL",
      );
    }
  });

  dom.logAgentSelect?.addEventListener("change", () => {
    if (dom.logAgentSelect.value) openLogsForAgent(dom.logAgentSelect.value);
  });
  dom.btnLogRefresh?.addEventListener("click", () => {
    if (selectedLogAgent) pollAgentLogs(selectedLogAgent);
  });
  dom.logAutoscroll?.addEventListener("click", () => {
    autoScrollLogs = !autoScrollLogs;
    dom.logAutoscroll.textContent = autoScrollLogs ? "Auto-scroll: ON" : "Auto-scroll: OFF";
    dom.logAutoscroll.classList.toggle("active", autoScrollLogs);
  });
  dom.btnLogStopAgent?.addEventListener("click", async () => {
    if (!selectedLogAgent) return;
    await apiPost(`/api/agents/${encodeURIComponent(selectedLogAgent)}/stop`);
    pollAgentLogs(selectedLogAgent);
    const snap = await apiGet("/api/snapshot");
    renderSnapshot(snap);
  });

  dom.filterChips?.addEventListener("click", (ev) => {
    const chip = ev.target.closest(".chip");
    if (!chip) return;
    activeTypeFilter = chip.dataset.filter || "ALL";
    dom.filterChips.querySelectorAll(".chip").forEach((c) => c.classList.toggle("active", c === chip));
    renderFeed();
  });

  dom.agentFilter?.addEventListener("change", () => {
    activeAgentFilter = dom.agentFilter.value || "ALL";
    renderFeed();
  });

  dom.tabWal?.addEventListener("click", () => {
    dom.tabWal.classList.add("active");
    dom.tabTomb?.classList.remove("active");
    if (dom.vaultWal) dom.vaultWal.hidden = false;
    if (dom.vaultTomb) dom.vaultTomb.hidden = true;
  });

  dom.tabTomb?.addEventListener("click", () => {
    dom.tabTomb.classList.add("active");
    dom.tabWal?.classList.remove("active");
    if (dom.vaultTomb) dom.vaultTomb.hidden = false;
    if (dom.vaultWal) dom.vaultWal.hidden = true;
  });

  // Responsive drawer & desktop collapse toggles + backdrop
  dom.btnToggleFleet?.addEventListener("click", () => toggleFleetPane());
  dom.btnMobileFleet?.addEventListener("click", () => toggleFleetPane(true));
  dom.btnCollapseFleet?.addEventListener("click", () => toggleFleetPane(false));
  dom.btnToggleRail?.addEventListener("click", () => toggleRailPane());
  dom.btnMobileRail?.addEventListener("click", () => toggleRailPane(true));
  dom.btnCollapseRail?.addEventListener("click", () => toggleRailPane(false));
  dom.drawerBackdrop?.addEventListener("click", closeMobileDrawers);

  // Canvas zoom toolbar buttons
  dom.btnZoomIn?.addEventListener("click", () => {
    if (busCanvas && typeof busCanvas.zoomIn === "function") {
      busCanvas.zoomIn();
      zoomLevel = Math.min(2.5, (zoomLevel || 1) + 0.2);
    }
  });
  dom.btnZoomOut?.addEventListener("click", () => {
    if (busCanvas && typeof busCanvas.zoomOut === "function") {
      busCanvas.zoomOut();
      zoomLevel = Math.max(0.45, (zoomLevel || 1) - 0.2);
    }
  });
  dom.btnZoomReset?.addEventListener("click", () => {
    if (busCanvas && typeof busCanvas.resetZoom === "function") {
      busCanvas.resetZoom();
      zoomLevel = 1;
    } else if (busCanvas) {
      busCanvas.resize();
    }
  });

  // Resize canvases and sync drawers on viewport resize
  window.addEventListener("resize", () => {
    if (window.innerWidth >= 1280) closeMobileDrawers();
    syncDrawerBackdrop();
    if (busCanvas) busCanvas.resize();
    if (seqRenderer && typeof seqRenderer.resize === "function") seqRenderer.resize();
  });

  dom.btnToggleFleet?.setAttribute("aria-expanded", "true");
  dom.btnToggleFleet?.classList.add("active");
  dom.btnToggleRail?.setAttribute("aria-expanded", "true");
  dom.btnToggleRail?.classList.add("active");

  dom.inspectorOpen?.addEventListener("click", () => dom.inspector?.classList.toggle("open"));
  dom.inspectorClose?.addEventListener("click", () => dom.inspector?.classList.remove("open"));
}

async function initMissionControl() {
  busCanvas = new MesiBusCanvas(dom.busCanvas, showInspector);
  seqRenderer = new SequenceTimelineRenderer(dom.sequenceCanvas, (item) => showInspector(item));

  bindEvents();

  try {
    const cfg = await apiGet("/api/config");
    if (Array.isArray(cfg.models) && cfg.models.length > 0) {
      configModels = cfg.models;
    }
    if (dom.modelSelect) {
      dom.modelSelect.innerHTML = configModels
        .map((m) => `<option value="${escapeHtml(m)}">${escapeHtml(m)}</option>`)
        .join("");
    }
    let savedWorkspace = "";
    try {
      savedWorkspace = localStorage.getItem(LAST_WORKSPACE_KEY) || "";
    } catch {
      savedWorkspace = "";
    }
    if (dom.repoDirInput) {
      dom.repoDirInput.value = cfg.default_repo || savedWorkspace || "";
    }
    const rlDef = cfg.rate_limit_defaults || {};
    if (dom.maxConcurrentInput && rlDef.max_concurrent_per_provider != null) {
      dom.maxConcurrentInput.value = String(rlDef.max_concurrent_per_provider);
    }
    if (dom.staggerInput && rlDef.stagger_secs != null) {
      dom.staggerInput.value = String(rlDef.stagger_secs);
    }
    if (dom.maxRetriesInput && rlDef.max_retries != null) {
      dom.maxRetriesInput.value = String(rlDef.max_retries);
    }
    if (dom.cooldownInput && rlDef.base_cooldown_secs != null) {
      dom.cooldownInput.value = String(rlDef.base_cooldown_secs);
    }
    if (dom.autoFallbackCheck && typeof rlDef.auto_fallback === "boolean") {
      dom.autoFallbackCheck.checked = rlDef.auto_fallback;
    }
    renderRecentWorkspaces();
    await checkRepo();
  } catch (err) {
    setFeedback(`Config init error: ${err.message}`, "err");
  }

  setAgentCount(3);

  try {
    const snap = await apiGet("/api/snapshot");
    liveEvents = (snap.events || []).slice();
    renderSnapshot(snap);
  } catch {
    // WebSocket will hydrate
  }

  connectWS();

  // Single clean 1s ticker for live clocks, cooldown countdowns, lease TTL bars, and sparkline
  tickerHandle = setInterval(() => {
    const nowSec = Date.now() / 1000;
    dom.fleetRoster?.querySelectorAll(".agent-card").forEach((card) => {
      const aid = card.dataset.agentId;
      const mgr = (currentSnapshot.managed_agents || []).find((m) => m.id === aid);
      if (!mgr) return;
      const clock = card.querySelector(".elapsed-clock");
      if (clock && mgr.started_at && ["running", "queued", "cooling_down", "retrying"].includes(mgr.status)) {
        clock.textContent = formatDuration(nowSec - mgr.started_at);
      }
      if (mgr.status === "cooling_down" && mgr.cooldown_until) {
        const badge = card.querySelector(".status-badge");
        if (badge) {
          const rem = Math.max(0, Math.ceil(mgr.cooldown_until - nowSec));
          badge.textContent = `cooldown ${rem}s`;
        }
      }
    });
    renderProviderHealth(currentSnapshot);
    if (activeTab === "vault") renderLeasesAndVault();
    updateSparkline();
  }, 1000);
}

initMissionControl();
