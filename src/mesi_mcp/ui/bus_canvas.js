/**
 * MesiBusCanvas — 60fps Hardware Silicon Die / CPU Cache-Coherency Visualizer.
 */

export class MesiBusCanvas {
  constructor(canvasEl, onNodeSelect) {
    this.canvas = canvasEl;
    this.onNodeSelect = typeof onNodeSelect === "function" ? onNodeSelect : () => {};
    this.ctx = this.canvas.getContext("2d");
    this.dpr = window.devicePixelRatio || 1;
    this.viewWidth = 800;
    this.viewHeight = 400;

    this.colors = {
      bg: "#06090f",
      spine: "#0e1a2b",
      trace: "rgba(90, 145, 190, 0.22)",
      divider: "rgba(110, 175, 225, 0.32)",
      fg: "#d9e8f7",
      muted: "#657f99",
      M: "#ffb020",
      E: "#00e5ff",
      S: "#22c55e",
      I: "#ff2e63",
    };

    this.snapshot = { agents: [], leases: [], readers: {}, invalidations: {}, events: [] };
    this.coreNodes = [];
    this.cacheNodes = [];
    this.packets = [];
    this.shockwaves = [];
    this.selectedId = null;
    this.phase = 0;

    this.resize = this.resize.bind(this);
    this._animate = this._animate.bind(this);
    this._handleClick = this._handleClick.bind(this);

    window.addEventListener("resize", this.resize);
    this.canvas.addEventListener("click", this._handleClick);
    this.resize();
    this.running = true;
    requestAnimationFrame(this._animate);
  }

  resize() {
    const rect = this.canvas.getBoundingClientRect();
    this.dpr = window.devicePixelRatio || 1;
    this.viewWidth = Math.max(320, rect.width || 800);
    this.viewHeight = Math.max(220, rect.height || 400);
    this.canvas.width = Math.floor(this.viewWidth * this.dpr);
    this.canvas.height = Math.floor(this.viewHeight * this.dpr);
    this.ctx.setTransform(this.dpr, 0, 0, this.dpr, 0, 0);
    this._layoutNodes();
  }

  updateState(snapshot) {
    this.snapshot = snapshot || { agents: [], leases: [], readers: {}, invalidations: {}, events: [] };
    this._layoutNodes();
  }

  triggerPulse(event) {
    if (!event) return;
    const type = (event.type || "EVENT").toUpperCase();
    const payload = event.payload || {};
    const agentId = payload.agent_id || "";
    const filePath = payload.file || payload.rel_path || "";

    const srcCore = this.coreNodes.find((n) => n.id === agentId) || this.coreNodes[0] || null;
    const dstCache = this.cacheNodes.find((n) => n.id === filePath) || this.cacheNodes[0] || null;
    const spineY = this.viewHeight * 0.5;
    const spineX = this.viewWidth * 0.5;

    let color = this.colors.E;
    if (type === "GUIDANCE") color = this.colors.S;
    else if (type === "AST_SIG_CHANGED" || type === "MESI_INVALIDATE" || type === "TOMBSTONE") color = this.colors.I;
    else if (type === "READ") color = this.colors.M;

    if (type === "AST_SIG_CHANGED" || type === "MESI_INVALIDATE") {
      this.shockwaves.push({
        x: spineX,
        y: spineY,
        radius: 26,
        maxRadius: Math.max(this.viewWidth, this.viewHeight) * 0.55,
        alpha: 0.95,
        color: this.colors.I,
      });
    }

    const startX = srcCore ? srcCore.x : spineX;
    const startY = srcCore ? srcCore.y + 22 : 60;
    const endX = dstCache ? dstCache.x : spineX;
    const endY = dstCache ? dstCache.y - 22 : this.viewHeight - 60;

    this.packets.push({
      startX,
      startY,
      midY: spineY,
      endX,
      endY,
      progress: 0,
      speed: 0.022,
      color,
      label: type,
    });
  }

  _layoutNodes() {
    const w = this.viewWidth;
    const h = this.viewHeight;
    const agents = this.snapshot.agents || [];
    const leases = this.snapshot.leases || [];
    const readers = this.snapshot.readers || {};
    const invalidations = this.snapshot.invalidations || {};

    this.coreNodes = agents.map((ag, idx) => {
      const x = ((idx + 1) / (agents.length + 1)) * w;
      const y = 58;
      let mesi = "S";
      if (ag.state === "invalid" || ag.invalidations > 0) mesi = "I";
      else if (ag.state === "exclusive" || ag.leases > 0) mesi = "E";
      else if (ag.state === "modified") mesi = "M";
      return {
        kind: "agent",
        id: ag.id,
        label: ag.id,
        state: mesi,
        x,
        y,
        w: Math.min(165, Math.max(110, (w - 40) / Math.max(agents.length, 1) - 14)),
        h: 46,
        data: ag,
      };
    });

    const fileMap = new Map();
    for (const [fp, list] of Object.entries(readers)) {
      fileMap.set(fp, { file: fp, readers: list, leases: [], invalidations: [] });
    }
    for (const l of leases) {
      if (!fileMap.has(l.file)) fileMap.set(l.file, { file: l.file, readers: [], leases: [], invalidations: [] });
      fileMap.get(l.file).leases.push(l);
    }
    for (const [aid, fields] of Object.entries(invalidations)) {
      for (const [field, diff] of Object.entries(fields)) {
        const fp = field.split(":")[0];
        if (!fileMap.has(fp)) fileMap.set(fp, { file: fp, readers: [], leases: [], invalidations: [] });
        fileMap.get(fp).invalidations.push({ agent: aid, field, diff });
      }
    }

    const files = Array.from(fileMap.values()).slice(0, 8);
    this.cacheNodes = files.map((entry, idx) => {
      const x = ((idx + 1) / (files.length + 1)) * w;
      const y = h - 62;
      let mesi = "S";
      if (entry.invalidations.length > 0) mesi = "I";
      else if (entry.leases.length > 0) mesi = "E";
      return {
        kind: "file",
        id: entry.file,
        label: entry.file.split("/").slice(-2).join("/"),
        state: mesi,
        x,
        y,
        w: Math.min(180, Math.max(115, (w - 40) / Math.max(files.length, 1) - 14)),
        h: 46,
        data: entry,
      };
    });
  }

  _handleClick(ev) {
    const rect = this.canvas.getBoundingClientRect();
    const mx = ev.clientX - rect.left;
    const my = ev.clientY - rect.top;

    for (const node of [...this.coreNodes, ...this.cacheNodes]) {
      if (
        mx >= node.x - node.w / 2 &&
        mx <= node.x + node.w / 2 &&
        my >= node.y - node.h / 2 &&
        my <= node.y + node.h / 2
      ) {
        this.selectedId = node.id;
        this.onNodeSelect({
          kind: node.kind,
          id: node.id,
          label: node.label,
          state: node.state,
          data: node.data,
        });
        return;
      }
    }
  }

  _animate() {
    if (!this.running) return;
    this.phase += 0.03;
    this._draw();
    requestAnimationFrame(this._animate);
  }

  _draw() {
    const ctx = this.ctx;
    const w = this.viewWidth;
    const h = this.viewHeight;
    const spineY = h * 0.5;
    const spineX = w * 0.5;

    ctx.clearRect(0, 0, w, h);

    // Circuit traces from nodes to central MESI bus spine
    ctx.lineWidth = 1.5;
    for (const node of this.coreNodes) {
      ctx.strokeStyle = this.colors.trace;
      ctx.beginPath();
      ctx.moveTo(node.x, node.y + node.h / 2);
      ctx.lineTo(node.x, spineY);
      ctx.lineTo(spineX, spineY);
      ctx.stroke();
    }
    for (const node of this.cacheNodes) {
      ctx.strokeStyle = node.state === "I" ? "rgba(255, 46, 99, 0.35)" : this.colors.trace;
      ctx.beginPath();
      ctx.moveTo(node.x, node.y - node.h / 2);
      ctx.lineTo(node.x, spineY);
      ctx.lineTo(spineX, spineY);
      ctx.stroke();
    }

    // Central MESI Coherency Bus Spine
    ctx.strokeStyle = this.colors.divider;
    ctx.lineWidth = 2;
    ctx.beginPath();
    ctx.moveTo(32, spineY);
    ctx.lineTo(w - 32, spineY);
    ctx.stroke();

    // Watcher / Redis Hot-Plane Core Hub
    const pulseR = 26 + 5 * Math.sin(this.phase * 1.4);
    ctx.fillStyle = this.colors.spine;
    ctx.strokeStyle = this.colors.E;
    ctx.lineWidth = 2;
    ctx.beginPath();
    ctx.arc(spineX, spineY, 24, 0, Math.PI * 2);
    ctx.fill();
    ctx.stroke();

    ctx.strokeStyle = "rgba(0, 229, 255, 0.32)";
    ctx.lineWidth = 1.5;
    ctx.beginPath();
    ctx.arc(spineX, spineY, pulseR, 0, Math.PI * 2);
    ctx.stroke();

    ctx.fillStyle = this.colors.E;
    ctx.font = "bold 9px monospace";
    ctx.textAlign = "center";
    ctx.fillText("MESI BUS", spineX, spineY - 2);
    ctx.fillStyle = this.colors.muted;
    ctx.font = "8px monospace";
    ctx.fillText("AST + REDIS", spineX, spineY + 10);

    // Shockwaves
    for (let i = this.shockwaves.length - 1; i >= 0; i--) {
      const sw = this.shockwaves[i];
      sw.radius += 5.5;
      sw.alpha *= 0.95;
      ctx.strokeStyle = `rgba(255, 46, 99, ${sw.alpha})`;
      ctx.lineWidth = 2.5;
      ctx.beginPath();
      ctx.arc(sw.x, sw.y, sw.radius, 0, Math.PI * 2);
      ctx.stroke();
      if (sw.radius >= sw.maxRadius || sw.alpha < 0.04) {
        this.shockwaves.splice(i, 1);
      }
    }

    // Signal packets traveling orthogonal PCB traces
    for (let i = this.packets.length - 1; i >= 0; i--) {
      const p = this.packets[i];
      p.progress += p.speed;
      if (p.progress >= 1) {
        this.packets.splice(i, 1);
        continue;
      }
      const t = p.progress;
      let px, py;
      if (t < 0.35) {
        const u = t / 0.35;
        px = p.startX;
        py = p.startY + (p.midY - p.startY) * u;
      } else if (t < 0.7) {
        const u = (t - 0.35) / 0.35;
        px = p.startX + (p.endX - p.startX) * u;
        py = p.midY;
      } else {
        const u = (t - 0.7) / 0.3;
        px = p.endX;
        py = p.midY + (p.endY - p.midY) * u;
      }

      ctx.shadowColor = p.color;
      ctx.shadowBlur = 12;
      ctx.fillStyle = p.color;
      ctx.beginPath();
      ctx.arc(px, py, 4.5, 0, Math.PI * 2);
      ctx.fill();
      ctx.shadowBlur = 0;
    }

    // Draw Agent Cores & Cache-Lines
    for (const node of this.coreNodes) this._drawChip(ctx, node, true);
    for (const node of this.cacheNodes) this._drawChip(ctx, node, false);
  }

  _drawChip(ctx, node, isAgent) {
    const color = this.colors[node.state] || this.colors.S;
    const x0 = node.x - node.w / 2;
    const y0 = node.y - node.h / 2;
    const selected = this.selectedId === node.id;

    ctx.fillStyle = "#0b1422";
    ctx.strokeStyle = selected ? "#ffffff" : color;
    ctx.lineWidth = selected ? 2 : 1.5;
    ctx.fillRect(x0, y0, node.w, node.h);
    ctx.strokeRect(x0, y0, node.w, node.h);

    // MESI LED badge
    ctx.fillStyle = color;
    ctx.fillRect(x0 + 6, y0 + 6, 14, 14);
    ctx.fillStyle = "#06090f";
    ctx.font = "bold 9px monospace";
    ctx.textAlign = "center";
    ctx.fillText(node.state, x0 + 13, y0 + 16);

    // Node label
    ctx.fillStyle = this.colors.fg;
    ctx.font = "10px monospace";
    ctx.textAlign = "left";
    const maxChars = Math.max(8, Math.floor((node.w - 30) / 6));
    const lbl = node.label.length > maxChars ? "…" + node.label.slice(-(maxChars - 1)) : node.label;
    ctx.fillText(lbl, x0 + 25, y0 + 16);

    // Sub-stats row
    ctx.fillStyle = this.colors.muted;
    ctx.font = "9px monospace";
    if (isAgent) {
      ctx.fillText(
        `L:${node.data.leases || 0} R:${node.data.readers || 0} I:${node.data.invalidations || 0}`,
        x0 + 8,
        y0 + 36,
      );
    } else {
      const rLen = (node.data.readers || []).length;
      const lLen = (node.data.leases || []).length;
      ctx.fillText(`readers:${rLen} leases:${lLen}`, x0 + 8, y0 + 36);
    }
  }
}
