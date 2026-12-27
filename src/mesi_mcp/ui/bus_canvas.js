/**
 * MESI-Bus Interactive Agent Communication Visualizers:
 * 1. MesiBusCanvas — Interactive Agent-to-Agent Communication & Cache-Coherency Graph
 * 2. SequenceTimelineRenderer — Chronological Swimlane Sequence Diagram
 */

const AGENT_PALETTE = [
  "#38bdf8",
  "#34d399",
  "#a78bfa",
  "#f472b6",
  "#fbbf24",
  "#2dd4bf",
  "#fb7185",
  "#818cf8",
];

function agentColor(id) {
  let h = 0;
  for (let i = 0; i < id.length; i++) {
    h = (h * 31 + id.charCodeAt(i)) >>> 0;
  }
  return AGENT_PALETTE[h % AGENT_PALETTE.length];
}

function roundRect(ctx, x, y, w, h, r) {
  const rad = Math.min(r, w / 2, h / 2);
  ctx.beginPath();
  ctx.moveTo(x + rad, y);
  ctx.arcTo(x + w, y, x + w, y + h, rad);
  ctx.arcTo(x + w, y + h, x, y + h, rad);
  ctx.arcTo(x, y + h, x, y, rad);
  ctx.arcTo(x, y, x + rad, y, rad);
  ctx.closePath();
}

function quadPoint(p0, p1, p2, t) {
  const u = 1 - t;
  return {
    x: u * u * p0.x + 2 * u * t * p1.x + t * t * p2.x,
    y: u * u * p0.y + 2 * u * t * p1.y + t * t * p2.y,
  };
}

export class MesiBusCanvas {
  constructor(canvasEl, onSelect) {
    this.canvas = canvasEl;
    this.onSelect = typeof onSelect === "function" ? onSelect : () => {};
    this.ctx = this.canvas.getContext("2d");
    this.dpr = window.devicePixelRatio || 1;
    this.viewWidth = 800;
    this.viewHeight = 460;

    this.colors = {
      bg: "#070b14",
      card: "#0f172a",
      cardSel: "#1e293b",
      border: "rgba(148, 163, 184, 0.28)",
      fg: "#e2e8f0",
      muted: "#94a3b8",
      M: "#f59e0b",
      E: "#38bdf8",
      S: "#22c55e",
      I: "#f43f5e",
      GUIDANCE: "#34d399",
      INTENT: "#38bdf8",
      CONTEXT: "#22d3ee",
      HANDOFF: "#a78bfa",
      AGENT_PAUSED: "#f43f5e",
      AGENT_RESUMED: "#34d399",
      READ: "#f59e0b",
      TOMBSTONE: "#f43f5e",
      AGENT_RATE_LIMITED: "#f59e0b",
      AGENT_COOLDOWN: "#f59e0b",
      AGENT_RETRYING: "#34d399",
      AGENT_QUEUED: "#94a3b8",
    };

    this.snapshot = {
      agents: [],
      managed_agents: [],
      leases: [],
      readers: {},
      invalidations: {},
      events: [],
    };
    this.graphData = { nodes: [], edges: [] };
    this.showFiles = true;
    this.showGraph = true;
    this.selectedId = null;
    this.agentNodes = [];
    this.fileNodes = [];
    this.graphEdges = [];
    this.commEdges = [];
    this.packets = [];
    this.shockwaves = [];
    this.phase = 0;
    this.running = true;

    this.resize = this.resize.bind(this);
    this._animate = this._animate.bind(this);
    this._handleClick = this._handleClick.bind(this);

    window.addEventListener("resize", this.resize);
    this.canvas.addEventListener("click", this._handleClick);
    this.resize();
    requestAnimationFrame(this._animate);
  }

  resize() {
    const rect = this.canvas.getBoundingClientRect();
    this.dpr = window.devicePixelRatio || 1;
    this.viewWidth = Math.max(360, rect.width || 800);
    this.viewHeight = Math.max(260, rect.height || 460);
    this.canvas.width = Math.floor(this.viewWidth * this.dpr);
    this.canvas.height = Math.floor(this.viewHeight * this.dpr);
    this.ctx.setTransform(this.dpr, 0, 0, this.dpr, 0, 0);
    this._layout();
  }

  setShowFiles(show) {
    this.showFiles = Boolean(show);
    this._layout();
  }

  setShowGraph(show) {
    this.showGraph = Boolean(show);
    this._layout();
  }

  setGraphData(graphData) {
    this.graphData = graphData || { nodes: [], edges: [] };
    this._layout();
  }

  updateState(snapshot) {
    this.snapshot = snapshot || this.snapshot;
    this._layout();
  }

  triggerPulse(event) {
    if (!event) return;
    const type = (event.type || "EVENT").toUpperCase();
    const p = event.payload || {};
    const senderId = p.agent_id || "";
    const targetId = p.target || "";
    const filePath = p.file || p.rel_path || "";

    const src = this.agentNodes.find((n) => n.id === senderId) || null;
    const hub = { x: this.viewWidth * 0.5, y: this.viewHeight * 0.52 };
    const originFile = filePath ? this.fileNodes.find((f) => f.id === filePath) : null;
    const start = src ? { x: src.x, y: src.y } : hub;

    let color = this.colors[type] || this.colors.E;
    if (type === "AST_SIG_CHANGED" || type === "MESI_INVALIDATE") color = this.colors.I;

    if (type === "AST_SIG_CHANGED" || type === "MESI_INVALIDATE" || type === "TOMBSTONE") {
      const waveOrigin = originFile || src || hub;
      this.shockwaves.push({
        x: waveOrigin.x,
        y: waveOrigin.y,
        r: 18,
        maxR: Math.max(this.viewWidth, this.viewHeight) * 0.45,
        alpha: 0.9,
        color: this.colors.I,
      });
      // Reverse-BFS multi-hop blast shockwave packets along affected dependent files
      const affected = Array.isArray(p.affected_files) ? p.affected_files : [];
      for (const depPath of affected) {
        if (!depPath || depPath === filePath) continue;
        const depNode = this.fileNodes.find((f) => f.id === depPath);
        if (depNode) {
          this.packets.push(this._makePacket({ x: waveOrigin.x, y: waveOrigin.y }, { x: depNode.x, y: depNode.y }, this.colors.I, true));
        }
      }
    }

    if (type === "GUIDANCE" && !targetId) {
      const peers = this.agentNodes.filter((n) => n.id !== senderId);
      if (peers.length > 0) {
        for (const peer of peers) {
          this.packets.push(this._makePacket(start, { x: peer.x, y: peer.y }, color, true));
        }
        return;
      }
    }

    const dstAgent = targetId ? this.agentNodes.find((n) => n.id === targetId) : null;
    const dstFile = filePath ? this.fileNodes.find((n) => n.id === filePath) : null;
    const end = dstAgent
      ? { x: dstAgent.x, y: dstAgent.y }
      : dstFile
        ? { x: dstFile.x, y: dstFile.y }
        : hub;

    this.packets.push(this._makePacket(start, end, color, false));
  }

  _makePacket(start, end, color, isArc) {
    const mx = (start.x + end.x) * 0.5;
    const my = (start.y + end.y) * 0.5;
    const dx = end.x - start.x;
    const curveLift = isArc || Math.abs(start.y - end.y) < 30 ? -Math.min(75, Math.abs(dx) * 0.25 + 28) : 0;
    return {
      p0: { x: start.x, y: start.y },
      p1: { x: mx, y: my + curveLift },
      p2: { x: end.x, y: end.y },
      t: 0,
      speed: 0.024,
      color,
    };
  }

  _layout() {
    const w = this.viewWidth;
    const h = this.viewHeight;
    const agents = this.snapshot.agents || [];
    const managedMap = new Map(
      (this.snapshot.managed_agents || []).map((m) => [m.id, m]),
    );
    const events = this.snapshot.events || [];

    // Count messages sent/received per agent
    const msgCounts = new Map();
    const lastAction = new Map();
    for (const ev of events) {
      const p = ev.payload || {};
      const aid = p.agent_id;
      if (aid) {
        msgCounts.set(aid, (msgCounts.get(aid) || 0) + 1);
        lastAction.set(aid, (ev.type || "EVENT").toUpperCase());
      }
    }

    // Place agents in clean staggered arc at upper half so peer arcs are unmistakable
    const n = agents.length;
    const topY = this.showFiles ? Math.min(115, h * 0.24) : h * 0.34;
    const spanW = Math.max(240, w - 80);
    const nodeW = Math.min(184, Math.max(122, spanW / Math.max(n, 1) - 18));

    this.agentNodes = agents.map((ag, idx) => {
      const frac = n === 1 ? 0.5 : idx / (n - 1);
      const x = n === 1 ? w * 0.5 : 40 + nodeW * 0.5 + frac * (spanW - nodeW);
      const arch = n > 2 ? Math.sin(frac * Math.PI) * 32 : 0;
      const y = topY - arch * 0.45;
      const mgr = managedMap.get(ag.id);
      const pStatus = mgr ? mgr.status : ag.process_status || "bus";
      const isRunning = pStatus === "running";
      const isWaiting = pStatus === "queued" || pStatus === "cooling_down" || pStatus === "retrying";
      const isRateLimited = Boolean((mgr && mgr.rate_limited) || ag.rate_limited || pStatus === "cooling_down");

      const isPaused = Boolean(ag.paused || (mgr && mgr.paused) || ag.state === "paused");
      let mesi = "S";
      if (isPaused || ag.state === "invalid" || ag.invalidations > 0) mesi = "I";
      else if (ag.state === "exclusive" || ag.leases > 0) mesi = "E";
      else if (ag.state === "modified") mesi = "M";

      return {
        kind: "agent",
        id: ag.id,
        label: ag.id,
        accent: agentColor(ag.id),
        mesi,
        running: isRunning,
        waiting: isWaiting,
        paused: isPaused,
        rateLimited: isRateLimited,
        processStatus: pStatus,
        msgs: msgCounts.get(ag.id) || 0,
        lastAction: lastAction.get(ag.id) || "",
        x,
        y,
        w: nodeW,
        h: 58,
        data: { ...ag, managed: mgr || null },
      };
    });

    // Shared Files / Cache-Line Strip at lower tier
    const fileMap = new Map();
    if (this.showFiles) {
      for (const [fp, rList] of Object.entries(this.snapshot.readers || {})) {
        fileMap.set(fp, { file: fp, readers: rList, leases: [], invalidations: [] });
      }
      for (const l of this.snapshot.leases || []) {
        if (!fileMap.has(l.file)) {
          fileMap.set(l.file, { file: l.file, readers: [], leases: [], invalidations: [] });
        }
        fileMap.get(l.file).leases.push(l);
      }
      for (const [aid, fields] of Object.entries(this.snapshot.invalidations || {})) {
        for (const [field, diff] of Object.entries(fields)) {
          const fp = field.split(":")[0];
          if (!fileMap.has(fp)) {
            fileMap.set(fp, { file: fp, readers: [], leases: [], invalidations: [] });
          }
          fileMap.get(fp).invalidations.push({ agent: aid, field, diff });
        }
      }
    }

    const files = Array.from(fileMap.values()).slice(0, 7);
    if (this.showGraph && files.length < 7 && Array.isArray(this.graphData?.nodes)) {
      const seenFiles = new Set(files.map((x) => x.file));
      for (const gn of this.graphData.nodes) {
        if (files.length >= 7) break;
        if (gn.rel_path && !seenFiles.has(gn.rel_path)) {
          seenFiles.add(gn.rel_path);
          files.push({
            file: gn.rel_path,
            readers: [],
            leases: [],
            invalidations: [],
            degree: gn.degree || 0,
          });
        }
      }
    }
    const fn = files.length;
    const fSpanW = Math.max(240, w - 80);
    const fNodeW = Math.min(176, Math.max(118, fSpanW / Math.max(fn, 1) - 16));
    const fileY = h - 78;

    this.fileNodes = files.map((entry, idx) => {
      const frac = fn === 1 ? 0.5 : idx / (fn - 1);
      const x = fn === 1 ? w * 0.5 : 40 + fNodeW * 0.5 + frac * (fSpanW - fNodeW);
      let mesi = "S";
      if (entry.invalidations.length > 0) mesi = "I";
      else if (entry.leases.length > 0) mesi = "E";
      return {
        kind: "file",
        id: entry.file,
        label: entry.file.split("/").slice(-2).join("/"),
        mesi,
        x,
        y: fileY,
        w: fNodeW,
        h: 48,
        data: entry,
      };
    });

    // Aggregate Agent <-> Agent & Agent <-> File communication edges from events
    const edgeMap = new Map();
    const agentNodeMap = new Map(this.agentNodes.map((a) => [a.id, a]));
    const fileNodeMap = new Map(this.fileNodes.map((f) => [f.id, f]));

    const upsertEdge = (fromId, toId, ev, isBroadcast = false) => {
      const fromNode = agentNodeMap.get(fromId);
      const toNode = agentNodeMap.get(toId) || fileNodeMap.get(toId);
      if (!fromNode || !toNode || fromId === toId) return;
      const key = `${fromId}::${toId}`;
      if (!edgeMap.has(key)) {
        edgeMap.set(key, {
          kind: "edge",
          id: key,
          from: fromId,
          to: toId,
          fromNode,
          toNode,
          isPeerToPeer: toNode.kind === "agent",
          isBroadcast,
          events: [],
          lastType: (ev.type || "EVENT").toUpperCase(),
        });
      }
      const edge = edgeMap.get(key);
      edge.events.push(ev);
      edge.lastType = (ev.type || "EVENT").toUpperCase();
    };

    for (const ev of events) {
      const type = (ev.type || "").toUpperCase();
      const p = ev.payload || {};
      const sender = p.agent_id;
      if (!sender || sender === "watcher") continue;

      if (type === "GUIDANCE") {
        if (p.target && agentNodeMap.has(p.target)) {
          upsertEdge(sender, p.target, ev, false);
        } else {
          for (const peer of this.agentNodes) {
            if (peer.id !== sender) upsertEdge(sender, peer.id, ev, true);
          }
        }
      } else if (type === "AST_SIG_CHANGED" || type === "MESI_INVALIDATE") {
        const rel = p.rel_path || "";
        const readers = (this.snapshot.readers || {})[rel] || [];
        for (const rId of readers) {
          if (rId !== sender) upsertEdge(sender, rId, ev, false);
        }
        if (rel && this.showFiles) upsertEdge(sender, rel, ev, false);
      } else if ((type === "INTENT" || type === "READ") && this.showFiles) {
        const fp = p.file || p.rel_path || "";
        if (fp) upsertEdge(sender, fp, ev, false);
      }
    }

    this.commEdges = Array.from(edgeMap.values());

    // Extract visible file-to-file Code Property Graph dependency edges
    const visibleGraphEdges = [];
    if (this.showGraph && this.showFiles && Array.isArray(this.graphData?.edges)) {
      const gNodes = new Map((this.graphData.nodes || []).map((n) => [n.id, n]));
      const seenPairs = new Set();
      for (const ge of this.graphData.edges) {
        const sRel = gNodes.get(ge.src)?.rel_path || (ge.src.startsWith("file:") ? ge.src.slice(5) : ge.src.split(":")[1]);
        const dRel = gNodes.get(ge.dst)?.rel_path || (ge.dst.startsWith("file:") ? ge.dst.slice(5) : ge.dst.split(":")[1]);
        const sNode = sRel ? fileNodeMap.get(sRel) : null;
        const dNode = dRel ? fileNodeMap.get(dRel) : null;
        if (!sNode || !dNode || sNode === dNode) continue;
        const gk = `${sRel}->${dRel}:${ge.kind}`;
        if (seenPairs.has(gk)) continue;
        seenPairs.add(gk);
        visibleGraphEdges.push({ fromNode: sNode, toNode: dNode, kind: ge.kind });
      }
    }
    this.graphEdges = visibleGraphEdges;
  }

  _edgeCurve(edge) {
    const p0 = { x: edge.fromNode.x, y: edge.fromNode.y };
    const p2 = { x: edge.toNode.x, y: edge.toNode.y };
    const mx = (p0.x + p2.x) * 0.5;
    const my = (p0.y + p2.y) * 0.5;
    const dx = p2.x - p0.x;
    const lift = edge.isPeerToPeer
      ? (edge.from < edge.to ? -1 : 1) * Math.min(72, Math.abs(dx) * 0.22 + 28)
      : 0;
    const p1 = { x: mx, y: my + lift };
    return { p0, p1, p2 };
  }

  _handleClick(ev) {
    const rect = this.canvas.getBoundingClientRect();
    const mx = ev.clientX - rect.left;
    const my = ev.clientY - rect.top;

    for (const node of [...this.agentNodes, ...this.fileNodes]) {
      if (
        mx >= node.x - node.w / 2 &&
        mx <= node.x + node.w / 2 &&
        my >= node.y - node.h / 2 &&
        my <= node.y + node.h / 2
      ) {
        this.selectedId = node.id;
        this.onSelect(node);
        return;
      }
    }

    for (const edge of this.commEdges) {
      const { p0, p1, p2 } = this._edgeCurve(edge);
      for (let step = 0; step <= 16; step++) {
        const pt = quadPoint(p0, p1, p2, step / 16);
        if (Math.hypot(mx - pt.x, my - pt.y) <= 13) {
          this.selectedId = edge.id;
          this.onSelect(edge);
          return;
        }
      }
    }
  }

  _animate() {
    if (!this.running) return;
    this.phase += 0.04;
    this._draw();
    requestAnimationFrame(this._animate);
  }

  _draw() {
    const ctx = this.ctx;
    const w = this.viewWidth;
    const h = this.viewHeight;
    const hubY = this.showFiles ? h * 0.55 : h * 0.72;
    const hubX = w * 0.5;

    ctx.clearRect(0, 0, w, h);

    // Subtle MESI Bus Hub
    const pulseR = 26 + 5 * Math.sin(this.phase * 0.9);
    ctx.strokeStyle = "rgba(56, 189, 248, 0.16)";
    ctx.lineWidth = 1.5;
    ctx.beginPath();
    ctx.moveTo(40, hubY);
    ctx.lineTo(w - 40, hubY);
    ctx.stroke();

    ctx.fillStyle = "#0b1426";
    ctx.strokeStyle = "rgba(56, 189, 248, 0.65)";
    ctx.lineWidth = 1.5;
    ctx.beginPath();
    ctx.arc(hubX, hubY, 24, 0, Math.PI * 2);
    ctx.fill();
    ctx.stroke();

    ctx.strokeStyle = "rgba(56, 189, 248, 0.25)";
    ctx.beginPath();
    ctx.arc(hubX, hubY, pulseR, 0, Math.PI * 2);
    ctx.stroke();

    ctx.fillStyle = "#7dd3fc";
    ctx.font = "700 9px monospace";
    ctx.textAlign = "center";
    ctx.fillText("MESI BUS", hubX, hubY + 3);

    // Draw Code Property Graph file dependency arcs (IMPORTS / CALLS / INHERITS / TESTS)
    if (this.showGraph && this.graphEdges.length > 0) {
      for (const ge of this.graphEdges) {
        const x0 = ge.fromNode.x;
        const y0 = ge.fromNode.y - ge.fromNode.h * 0.5;
        const x2 = ge.toNode.x;
        const y2 = ge.toNode.y - ge.toNode.h * 0.5;
        const cx = (x0 + x2) * 0.5;
        const cy = Math.min(y0, y2) - Math.min(54, Math.abs(x2 - x0) * 0.18 + 20);
        ctx.save();
        ctx.strokeStyle =
          ge.kind === "CALLS"
            ? "rgba(34, 211, 238, 0.45)"
            : ge.kind === "TESTS"
              ? "rgba(167, 139, 250, 0.4)"
              : "rgba(148, 163, 184, 0.3)";
        ctx.lineWidth = 1.25;
        ctx.setLineDash([3, 3]);
        ctx.beginPath();
        ctx.moveTo(x0, y0);
        ctx.quadraticCurveTo(cx, cy, x2, y2);
        ctx.stroke();
        ctx.restore();
      }
    }

    // Draw Communication Edges
    for (const edge of this.commEdges) {
      const { p0, p1, p2 } = this._edgeCurve(edge);
      const isConflict = edge.lastType === "AST_SIG_CHANGED" || edge.lastType === "MESI_INVALIDATE" || edge.lastType === "TOMBSTONE";
      const color = isConflict
        ? "rgba(244, 63, 94, 0.72)"
        : edge.isPeerToPeer
          ? "rgba(52, 211, 153, 0.62)"
          : "rgba(56, 189, 248, 0.36)";

      ctx.save();
      ctx.strokeStyle = this.selectedId === edge.id ? "#ffffff" : color;
      ctx.lineWidth = this.selectedId === edge.id ? 2.6 : edge.isPeerToPeer ? 2.0 : 1.4;
      if (edge.isBroadcast || isConflict) ctx.setLineDash([5, 4]);
      ctx.beginPath();
      ctx.moveTo(p0.x, p0.y);
      ctx.quadraticCurveTo(p1.x, p1.y, p2.x, p2.y);
      ctx.stroke();
      ctx.restore();

      // Count pill on midpoint of peer edges
      if (edge.isPeerToPeer) {
        const mid = quadPoint(p0, p1, p2, 0.5);
        const txt = `${edge.events.length}× ${edge.lastType.slice(0, 6)}`;
        ctx.font = "600 9px monospace";
        const tw = ctx.measureText(txt).width + 10;
        ctx.fillStyle = "#0b1324";
        ctx.strokeStyle = color;
        ctx.lineWidth = 1;
        roundRect(ctx, mid.x - tw / 2, mid.y - 8, tw, 16, 8);
        ctx.fill();
        ctx.stroke();
        ctx.fillStyle = "#e2e8f0";
        ctx.textAlign = "center";
        ctx.fillText(txt, mid.x, mid.y + 3);
      }
    }

    // Shockwaves
    for (let i = this.shockwaves.length - 1; i >= 0; i--) {
      const sw = this.shockwaves[i];
      sw.r += 5;
      sw.alpha *= 0.94;
      ctx.strokeStyle = `rgba(244, 63, 94, ${sw.alpha})`;
      ctx.lineWidth = 2;
      ctx.beginPath();
      ctx.arc(sw.x, sw.y, sw.r, 0, Math.PI * 2);
      ctx.stroke();
      if (sw.r >= sw.maxR || sw.alpha < 0.04) this.shockwaves.splice(i, 1);
    }

    // Animated Signal Packets
    for (let i = this.packets.length - 1; i >= 0; i--) {
      const pk = this.packets[i];
      pk.t += pk.speed;
      if (pk.t >= 1) {
        this.packets.splice(i, 1);
        continue;
      }
      const pt = quadPoint(pk.p0, pk.p1, pk.p2, pk.t);
      ctx.save();
      ctx.shadowColor = pk.color;
      ctx.shadowBlur = 12;
      ctx.fillStyle = pk.color;
      ctx.beginPath();
      ctx.arc(pt.x, pt.y, 4.5, 0, Math.PI * 2);
      ctx.fill();
      ctx.restore();
    }

    // Empty state guidance
    if (this.agentNodes.length === 0 && this.fileNodes.length === 0) {
      ctx.fillStyle = this.colors.muted;
      ctx.font = "13px sans-serif";
      ctx.textAlign = "center";
      ctx.fillText(
        "No active agents yet — choose count & click Launch Swarm, or click Simulate.",
        w * 0.5,
        h * 0.42,
      );
    }

    // Draw Agent Nodes
    for (const node of this.agentNodes) this._drawAgentNode(ctx, node);
    // Draw File Nodes
    for (const node of this.fileNodes) this._drawFileNode(ctx, node);
  }

  _drawAgentNode(ctx, node) {
    const x0 = node.x - node.w / 2;
    const y0 = node.y - node.h / 2;
    const selected = this.selectedId === node.id;
    const mesiColor = this.colors[node.mesi] || this.colors.S;

    if (node.running || node.rateLimited || node.waiting) {
      const glow = 0.25 + 0.2 * Math.sin(this.phase * 1.8);
      ctx.save();
      ctx.strokeStyle = node.rateLimited
        ? `rgba(245, 158, 11, ${glow})`
        : node.waiting
          ? `rgba(56, 189, 248, ${glow * 0.8})`
          : `rgba(34, 197, 94, ${glow})`;
      ctx.lineWidth = 4;
      roundRect(ctx, x0 - 3, y0 - 3, node.w + 6, node.h + 6, 10);
      ctx.stroke();
      ctx.restore();
    }

    ctx.fillStyle = selected ? this.colors.cardSel : this.colors.card;
    ctx.strokeStyle = selected
      ? "#ffffff"
      : node.rateLimited
        ? "#f59e0b"
        : node.running
          ? "#22c55e"
          : node.waiting
            ? "#38bdf8"
            : node.accent;
    ctx.lineWidth = selected ? 2 : 1.4;
    roundRect(ctx, x0, y0, node.w, node.h, 8);
    ctx.fill();
    ctx.stroke();

    // Accent strip on left
    ctx.fillStyle = node.accent;
    roundRect(ctx, x0 + 1, y0 + 6, 4, node.h - 12, 2);
    ctx.fill();

    // Agent ID
    ctx.fillStyle = "#f8fafc";
    ctx.font = "700 11px monospace";
    ctx.textAlign = "left";
    const maxChars = Math.max(8, Math.floor((node.w - 42) / 6.5));
    const lbl = node.label.length > maxChars ? `${node.label.slice(0, maxChars - 1)}…` : node.label;
    ctx.fillText(lbl, x0 + 12, y0 + 21);

    // MESI pill on top-right
    ctx.fillStyle = mesiColor;
    roundRect(ctx, x0 + node.w - 22, y0 + 9, 15, 15, 4);
    ctx.fill();
    ctx.fillStyle = "#06090f";
    ctx.font = "700 9px monospace";
    ctx.textAlign = "center";
    ctx.fillText(node.mesi, x0 + node.w - 14.5, y0 + 20);

    // Stats & status line
    ctx.fillStyle = node.rateLimited
      ? "#fbbf24"
      : node.running
        ? "#4ade80"
        : node.waiting
          ? "#7dd3fc"
          : this.colors.muted;
    ctx.font = "10px monospace";
    ctx.textAlign = "left";
    const st = node.paused
      ? "PAUSED"
      : node.processStatus === "cooling_down"
        ? "COOLDOWN"
        : node.processStatus === "queued"
          ? "QUEUED"
          : node.rateLimited
            ? "429 WAIT"
            : node.running
              ? "RUNNING"
              : node.lastAction || `L:${node.data.leases} R:${node.data.readers}`;
    ctx.fillText(`${st} · ${node.msgs} msg`, x0 + 12, y0 + 42);
  }

  _drawFileNode(ctx, node) {
    const x0 = node.x - node.w / 2;
    const y0 = node.y - node.h / 2;
    const selected = this.selectedId === node.id;
    const mesiColor = this.colors[node.mesi] || this.colors.S;

    ctx.fillStyle = selected ? this.colors.cardSel : "#0b1220";
    ctx.strokeStyle = selected ? "#ffffff" : mesiColor;
    ctx.lineWidth = selected ? 2 : 1.2;
    roundRect(ctx, x0, y0, node.w, node.h, 7);
    ctx.fill();
    ctx.stroke();

    ctx.fillStyle = mesiColor;
    roundRect(ctx, x0 + 8, y0 + 10, 14, 14, 3);
    ctx.fill();
    ctx.fillStyle = "#06090f";
    ctx.font = "700 9px monospace";
    ctx.textAlign = "center";
    ctx.fillText(node.mesi, x0 + 15, y0 + 20);

    ctx.fillStyle = "#cbd5e1";
    ctx.font = "10px monospace";
    ctx.textAlign = "left";
    const maxChars = Math.max(8, Math.floor((node.w - 34) / 6));
    const lbl = node.label.length > maxChars ? `…${node.label.slice(-(maxChars - 1))}` : node.label;
    ctx.fillText(lbl, x0 + 27, y0 + 20);

    ctx.fillStyle = this.colors.muted;
    ctx.font = "9px monospace";
    ctx.fillText(
      `readers:${(node.data.readers || []).length} leases:${(node.data.leases || []).length}`,
      x0 + 10,
      y0 + 38,
    );
  }
}

/**
 * Chronological Inter-Agent Swimlane Sequence Diagram Renderer.
 */
export class SequenceTimelineRenderer {
  constructor(canvasEl, onSelect) {
    this.canvas = canvasEl;
    this.onSelect = typeof onSelect === "function" ? onSelect : () => {};
    this.ctx = this.canvas.getContext("2d");
    this.dpr = window.devicePixelRatio || 1;
    this.viewWidth = 800;
    this.viewHeight = 260;

    this.colors = {
      bg: "#080d18",
      lifeline: "rgba(148, 163, 184, 0.22)",
      fg: "#e2e8f0",
      muted: "#94a3b8",
      INTENT: "#38bdf8",
      GUIDANCE: "#34d399",
      CONTEXT: "#22d3ee",
      HANDOFF: "#a78bfa",
      AGENT_PAUSED: "#f43f5e",
      AGENT_RESUMED: "#34d399",
      AST_SIG_CHANGED: "#f43f5e",
      MESI_INVALIDATE: "#f43f5e",
      TOMBSTONE: "#f43f5e",
      READ: "#f59e0b",
      AGENT_STARTED: "#22c55e",
      AGENT_EXITED: "#94a3b8",
      AGENT_KILLED: "#f43f5e",
      AGENT_RATE_LIMITED: "#f59e0b",
      AGENT_COOLDOWN: "#f59e0b",
      AGENT_RETRYING: "#34d399",
      AGENT_QUEUED: "#94a3b8",
    };

    this.agents = [];
    this.events = [];
    this.lanes = [];
    this.rows = [];

    this.resize = this.resize.bind(this);
    this._handleClick = this._handleClick.bind(this);
    window.addEventListener("resize", this.resize);
    this.canvas.addEventListener("click", this._handleClick);
    this.resize();
  }

  resize() {
    const parent = this.canvas.parentElement;
    const rect = parent ? parent.getBoundingClientRect() : this.canvas.getBoundingClientRect();
    this.dpr = window.devicePixelRatio || 1;
    this.viewWidth = Math.max(540, rect.width || 720);
    const neededH = 68 + Math.max(4, this.events.length) * 32;
    this.viewHeight = Math.max(220, neededH);
    this.canvas.style.width = `${this.viewWidth}px`;
    this.canvas.style.height = `${this.viewHeight}px`;
    this.canvas.width = Math.floor(this.viewWidth * this.dpr);
    this.canvas.height = Math.floor(this.viewHeight * this.dpr);
    this.ctx.setTransform(this.dpr, 0, 0, this.dpr, 0, 0);
    this.draw();
  }

  update(agents, events) {
    this.agents = agents || [];
    this.events = (events || []).slice(-35);
    this.resize();
  }

  _handleClick(ev) {
    const rect = this.canvas.getBoundingClientRect();
    const my = ev.clientY - rect.top;
    for (const row of this.rows) {
      if (my >= row.y - 13 && my <= row.y + 13) {
        this.onSelect({ kind: "message", id: row.event.id, data: row.event });
        return;
      }
    }
  }

  draw() {
    const ctx = this.ctx;
    const w = this.viewWidth;
    const h = this.viewHeight;

    ctx.fillStyle = this.colors.bg;
    ctx.fillRect(0, 0, w, h);

    const laneIds = [];
    const seen = new Set();
    for (const a of this.agents) {
      if (!seen.has(a.id)) {
        seen.add(a.id);
        laneIds.push(a.id);
      }
    }
    for (const ev of this.events) {
      const aid = ev.payload?.agent_id;
      const tgt = ev.payload?.target;
      if (aid && !seen.has(aid)) {
        seen.add(aid);
        laneIds.push(aid);
      }
      if (tgt && tgt !== "ALL" && !seen.has(tgt)) {
        seen.add(tgt);
        laneIds.push(tgt);
      }
    }
    if (!seen.has("All Peers")) laneIds.push("All Peers");

    const marginX = 56;
    const usableW = Math.max(200, w - marginX * 2);
    const colStep = laneIds.length > 1 ? usableW / (laneIds.length - 1) : 0;

    this.lanes = laneIds.map((id, idx) => ({
      id,
      x: laneIds.length === 1 ? w * 0.5 : marginX + idx * colStep,
      color: id === "All Peers" ? "#64748b" : agentColor(id),
    }));
    const laneMap = new Map(this.lanes.map((l) => [l.id, l]));

    // Vertical lifelines + header pills
    for (const lane of this.lanes) {
      ctx.strokeStyle = this.colors.lifeline;
      ctx.lineWidth = 1;
      ctx.beginPath();
      ctx.moveTo(lane.x, 38);
      ctx.lineTo(lane.x, h - 16);
      ctx.stroke();

      const lbl = lane.id.length > 15 ? `${lane.id.slice(0, 14)}…` : lane.id;
      ctx.font = "700 10px monospace";
      const pw = Math.min(118, ctx.measureText(lbl).width + 14);
      ctx.fillStyle = "#111a2e";
      ctx.strokeStyle = lane.color;
      ctx.lineWidth = 1.2;
      roundRect(ctx, lane.x - pw / 2, 10, pw, 22, 6);
      ctx.fill();
      ctx.stroke();
      ctx.fillStyle = this.colors.fg;
      ctx.textAlign = "center";
      ctx.fillText(lbl, lane.x, 24);
    }

    if (this.events.length === 0) {
      ctx.fillStyle = this.colors.muted;
      ctx.font = "12px sans-serif";
      ctx.textAlign = "center";
      ctx.fillText("Waiting for inter-agent messages & bus signals...", w * 0.5, h * 0.55);
      this.rows = [];
      return;
    }

    // Chronological rows advancing top-to-bottom
    this.rows = [];
    this.events.forEach((ev, idx) => {
      const y = 60 + idx * 32;
      const type = (ev.type || "EVENT").toUpperCase();
      const p = ev.payload || {};
      const senderId = p.agent_id || (type.startsWith("AST") ? "watcher" : laneIds[0]);
      const targetId = p.target && laneMap.has(p.target) ? p.target : "All Peers";
      const fromLane = laneMap.get(senderId) || this.lanes[0];
      const toLane = laneMap.get(targetId) || this.lanes[this.lanes.length - 1];
      const color = this.colors[type] || "#38bdf8";

      this.rows.push({ y, event: ev });

      const sx = fromLane.x;
      const rx = toLane.x === sx ? Math.min(w - 30, sx + 80) : toLane.x;

      ctx.save();
      ctx.strokeStyle = color;
      ctx.lineWidth = 1.8;
      if (targetId === "All Peers") ctx.setLineDash([5, 3]);
      ctx.beginPath();
      ctx.moveTo(sx, y);
      ctx.lineTo(rx, y);
      ctx.stroke();
      ctx.restore();

      // Arrowhead
      const dir = rx >= sx ? 1 : -1;
      ctx.fillStyle = color;
      ctx.beginPath();
      ctx.moveTo(rx, y);
      ctx.lineTo(rx - dir * 7, y - 4);
      ctx.lineTo(rx - dir * 7, y + 4);
      ctx.closePath();
      ctx.fill();

      // Sender dot
      ctx.beginPath();
      ctx.arc(sx, y, 3.5, 0, Math.PI * 2);
      ctx.fill();

      // Message label
      let summary = p.msg || p.plan || p.summary || (p.file ? `${p.file}:${p.symbol || ""}` : "");
      if (summary.length > 42) summary = `${summary.slice(0, 41)}…`;
      const text = `${type}${summary ? `: ${summary}` : ""}`;
      ctx.font = "10px monospace";
      const midX = (sx + rx) * 0.5;
      const tw = Math.min(usableW * 0.7, ctx.measureText(text).width + 12);
      ctx.fillStyle = "#0b1324";
      roundRect(ctx, midX - tw / 2, y - 16, tw, 15, 4);
      ctx.fill();
      ctx.fillStyle = color;
      ctx.textAlign = "center";
      ctx.fillText(text, midX, y - 5, tw - 6);
    });
  }
}
