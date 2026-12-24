/* Factory dashboard: renders data.json produced by factory_core.export.
   Generic across adapters: panels, alerts, events and a grid topology all come
   from the data file. No dependencies, no build step. */
"use strict";

const SVGNS = "http://www.w3.org/2000/svg";
const state = { data: null, cursor: 0, mode: null, playing: null, charts: [], hlTag: -1 };

// Sequential ramps (light -> dark). Dark mode reverses them so "near zero"
// recedes toward the dark surface.
const BLUE = ["#cce3fd", "#9dc8f7", "#6aabf1", "#338ced", "#257de0", "#2370cd", "#1b64be", "#1757ac", "#0e3d7e"];
const ORANGE = ["#fde6d6", "#fbcaa9", "#f8a878", "#f58a4e", "#f47230", "#dd5f1f", "#c04f17", "#9c3f12", "#7a310e"];
const STATUS_ICON = { good: "✓", warning: "▲", serious: "⊘", critical: "✕" };

const $ = (sel) => document.querySelector(sel);
const el = (tag, attrs = {}, ...children) => {
  const n = document.createElement(tag);
  for (const [k, v] of Object.entries(attrs)) {
    if (k === "class") n.className = v;
    else if (k === "text") n.textContent = v;
    else if (k.startsWith("on")) n.addEventListener(k.slice(2), v);
    else n.setAttribute(k, v);
  }
  for (const c of children) if (c != null) n.append(c);
  return n;
};
const svg = (tag, attrs = {}) => {
  const n = document.createElementNS(SVGNS, tag);
  for (const [k, v] of Object.entries(attrs)) n.setAttribute(k, v);
  return n;
};
const cssVar = (name) => getComputedStyle($(".viz-root")).getPropertyValue(name).trim();
const isDark = () => cssVar("color-scheme") === "dark";
const seriesColor = (i) => cssVar(`--series-${(i % 8) + 1}`);

// ---------- formatting ----------
function fmtClock(t) {
  const day = Math.floor(t / 86400);
  const h = Math.floor((t % 86400) / 3600);
  const m = Math.floor((t % 3600) / 60);
  const hm = `${String(h).padStart(2, "0")}:${String(m).padStart(2, "0")}`;
  return state.data && state.data.meta.end > 86400 ? `D${day + 1} ${hm}` : hm;
}
function fmtDuration(s) {
  if (s < 90) return `${Math.round(s)} s`;
  if (s < 5400) return `${(s / 60).toFixed(s < 600 ? 1 : 0)} min`;
  return `${(s / 3600).toFixed(1)} h`;
}
function fmtCompact(v) {
  const a = Math.abs(v);
  if (a >= 1e9) return `${(v / 1e9).toFixed(1)}B`;
  if (a >= 1e6) return `${(v / 1e6).toFixed(1)}M`;
  if (a >= 1e4) return `${(v / 1e3).toFixed(0)}K`;
  return v.toLocaleString("en-US", { maximumFractionDigits: a < 10 ? 2 : 0 });
}
function fmtValue(v, unit, axis = false) {
  if (v == null) return "–";
  switch (unit) {
    case "ratio": return `${(v * 100).toFixed(v === 0 || v >= 0.1 ? 0 : v >= 0.01 ? 1 : v >= 0.001 ? 2 : 3)}%`;
    case "seconds": return fmtDuration(v);
    case "per_min": return axis ? fmtCompact(v) : `${v.toFixed(v < 10 ? 2 : 1)}/min`;
    case "per_hour": return axis ? fmtCompact(v) : `${v.toFixed(v < 10 ? 1 : 0)}/h`;
    case "celsius": return `${Math.round(v)} °C`;
    case "count": return fmtCompact(Math.round(v * 10) / 10);
    case "per_second": return axis ? fmtCompact(v) : `${v.toFixed(v < 10 ? 2 : 0)}/s`;
    default: return fmtCompact(v);
  }
}
function niceMax(v) {
  if (!(v > 0)) return 1;
  const p = Math.pow(10, Math.floor(Math.log10(v)));
  for (const m of [1, 1.5, 2, 2.5, 3, 4, 5, 6, 8, 10]) if (m * p >= v) return m * p;
  return 10 * p;
}

// ---------- tooltip ----------
const tip = () => $("#tooltip");
function showTip(x, y, nodes) {
  const t = tip();
  t.replaceChildren(...nodes);
  t.hidden = false;
  const r = t.getBoundingClientRect();
  let left = x + 14, top = y + 14;
  if (left + r.width > window.innerWidth - 8) left = x - r.width - 14;
  if (top + r.height > window.innerHeight - 8) top = y - r.height - 14;
  t.style.left = `${Math.max(8, left)}px`;
  t.style.top = `${Math.max(8, top)}px`;
}
const hideTip = () => { tip().hidden = true; };
const ttRow = (label, value, color) => el("div", { class: "tt-row" },
  el("span", {}, color ? el("i", { class: "sw", style: `background:${color}` }) : null, label),
  el("b", { text: value }));

// ---------- line chart ----------
function makeChart(container, panel, opts) {
  const d = state.data;
  const card = el("div", { class: "card" });
  const now = el("span", { class: "now" });
  card.append(el("div", { class: "card-head" }, el("h3", { text: panel.title }), now));
  if (panel.description) card.append(el("p", { class: "desc", text: panel.description }));
  const series = panel.series.map((s, i) => ({ ...s, idx: i }));
  if (series.length >= 2) {
    const lg = el("div", { class: "legend" });
    series.forEach((s) => lg.append(el("span", { class: "key" },
      el("i", { class: "swatch-line", "data-series": s.idx }), s.label)));
    card.append(lg);
  }
  const box = el("div", { class: "chart" });
  card.append(box);
  card.append(tableView(panel));
  container.append(card);

  const chart = { panel, series, box, now, height: opts.height, alertPanel: opts.alertPanel, card };
  chart.render = () => renderChart(chart);
  chart.update = () => updateChartCursor(chart);
  state.charts.push(chart);
  return chart;
}

function tableView(panel) {
  const d = state.data;
  const det = el("details", { class: "table-view" }, el("summary", { text: "Table view" }));
  det.addEventListener("toggle", () => {
    if (!det.open || det.querySelector("table")) return;
    const every = Math.max(1, Math.round(1800 / d.meta.step));
    const head = el("tr", {}, el("th", { text: "Time" }), ...panel.series.map((s) => el("th", { text: s.label })));
    const rows = [];
    const n = panel.series.length ? panel.series[0].values.length : 0;
    for (let i = 0; i < n; i += every) {
      rows.push(el("tr", {}, el("td", { text: fmtClock(d.meta.start + i * d.meta.step) }),
        ...panel.series.map((s) => el("td", { text: fmtValue(s.values[i], panel.unit) }))));
    }
    det.append(el("div", { class: "scroll" }, el("table", {}, el("thead", {}, head), el("tbody", {}, ...rows))));
  });
  return det;
}

function renderChart(c) {
  const d = state.data;
  const { panel, series, box } = c;
  box.replaceChildren();
  const W = Math.max(280, box.clientWidth || 400);
  const H = c.height;
  const m = { l: 46, r: 12, t: 8, b: 22 };
  const iw = W - m.l - m.r, ih = H - m.t - m.b;
  const n = series.length ? series[0].values.length : Math.round((d.meta.end - d.meta.start) / d.meta.step) + 1;
  let vmax = 0;
  for (const s of series) for (const v of s.values) if (v != null && v > vmax) vmax = v;
  for (const r of panel.references || []) vmax = Math.max(vmax, r.value * 1.08);
  const ymax = panel.y_max != null ? Math.max(panel.y_max, vmax) : niceMax(vmax * 1.05);
  const x = (i) => m.l + (n > 1 ? (i / (n - 1)) * iw : 0);
  const y = (v) => m.t + ih - (v / ymax) * ih;
  const tOf = (i) => d.meta.start + i * d.meta.step;
  const iOf = (t) => Math.round((t - d.meta.start) / d.meta.step);
  Object.assign(c, { x, y, n, m, iw, ih, W, H, tOf, iOf, ymax });

  const root = svg("svg", { viewBox: `0 0 ${W} ${H}`, height: H, role: "img",
    "aria-label": `${panel.title}. ${series.map((s) => s.label).join(", ")}. Table view below.` });

  // alert bands (under everything)
  if (c.alertPanel) {
    for (const a of d.alerts) {
      if (a.panel !== c.alertPanel) continue;
      const x0 = x(iOf(a.start)), x1 = Math.max(x(iOf(a.end)), x0 + 2);
      const col = cssVar(`--${a.severity === "critical" ? "critical" : "warning"}`);
      root.append(svg("rect", { x: x0, y: m.t, width: x1 - x0, height: ih, fill: col, opacity: 0.12 }));
      root.append(svg("rect", { x: x0, y: m.t, width: x1 - x0, height: 3, fill: col, rx: 1 }));
    }
  }
  // grid + y axis
  const ticks = 4;
  const gy = svg("g", { class: "axis" });
  for (let k = 0; k <= ticks; k++) {
    const v = (ymax / ticks) * k;
    const yy = y(v);
    root.append(svg("line", { class: "gridline", x1: m.l, x2: m.l + iw, y1: yy, y2: yy }));
    const t = svg("text", { x: m.l - 6, y: yy + 4, "text-anchor": "end" });
    t.textContent = fmtValue(v, panel.unit, true);
    gy.append(t);
  }
  root.append(gy);
  // x axis
  const span = d.meta.end - d.meta.start;
  const stepH = span > 12 * 3600 ? (W < 520 ? 6 : 3) : 1;
  const gx = svg("g", { class: "axis" });
  gx.append(svg("line", { x1: m.l, x2: m.l + iw, y1: m.t + ih, y2: m.t + ih }));
  for (let t = 0; t <= span; t += stepH * 3600) {
    const xx = x(iOf(d.meta.start + t));
    const tx = svg("text", { x: xx, y: H - 6, "text-anchor": t === 0 ? "start" : t >= span ? "end" : "middle" });
    tx.textContent = fmtClock(d.meta.start + t);
    gx.append(tx);
  }
  root.append(gx);
  // reference lines
  for (const r of panel.references || []) {
    if (r.value > ymax) continue;
    const yy = y(r.value);
    root.append(svg("line", { class: "refline", x1: m.l, x2: m.l + iw, y1: yy, y2: yy }));
    const t = svg("text", { class: "reflabel", x: m.l + iw - 2, y: yy - 4, "text-anchor": "end" });
    t.textContent = `${r.label} ${fmtValue(r.value, panel.unit)}`;
    root.append(t);
  }
  // series
  series.forEach((s) => {
    let dstr = "", pen = false;
    s.values.forEach((v, i) => {
      if (v == null) { pen = false; return; }
      dstr += `${pen ? "L" : "M"}${x(i).toFixed(1)},${y(Math.min(v, ymax)).toFixed(1)}`;
      pen = true;
    });
    root.append(svg("path", { class: "series-line", d: dstr, stroke: seriesColor(s.idx) }));
  });
  // legend swatches pick up current theme colors
  c.card.querySelectorAll("[data-series]").forEach((sw) => { sw.style.background = seriesColor(+sw.dataset.series); });

  // cursor + hover layers
  c.cursorLine = svg("line", { class: "cursor-line", y1: m.t, y2: m.t + ih });
  root.append(c.cursorLine);
  const hover = svg("g", { visibility: "hidden" });
  const hline = svg("line", { class: "hover-line", y1: m.t, y2: m.t + ih });
  hover.append(hline);
  const dots = series.map((s) => {
    const dot = svg("circle", { r: 4, fill: seriesColor(s.idx), stroke: cssVar("--surface-1"), "stroke-width": 2 });
    hover.append(dot);
    return dot;
  });
  root.append(hover);
  const hit = svg("rect", { x: m.l, y: 0, width: iw, height: H, fill: "transparent" });
  root.append(hit);
  const idxAt = (ev) => {
    const r = root.getBoundingClientRect();
    const px = ((ev.clientX - r.left) / r.width) * W;
    return Math.max(0, Math.min(n - 1, Math.round(((px - m.l) / iw) * (n - 1))));
  };
  hit.addEventListener("mousemove", (ev) => {
    const i = idxAt(ev);
    hover.setAttribute("visibility", "visible");
    hline.setAttribute("x1", x(i)); hline.setAttribute("x2", x(i));
    const rows = [el("div", { class: "tt-title", text: fmtClock(tOf(i)) })];
    series.forEach((s, k) => {
      const v = s.values[i];
      if (v == null) { dots[k].setAttribute("visibility", "hidden"); }
      else {
        dots[k].setAttribute("visibility", "visible");
        dots[k].setAttribute("cx", x(i)); dots[k].setAttribute("cy", y(Math.min(v, ymax)));
      }
      rows.push(ttRow(s.label, fmtValue(v, panel.unit), seriesColor(s.idx)));
    });
    const firing = d.alerts.filter((a) => c.alertPanel && a.panel === c.alertPanel && a.start <= tOf(i) && tOf(i) <= a.end);
    for (const a of firing) rows.push(el("div", { class: "tt-row" }, el("span", {}, `${STATUS_ICON[a.severity === "critical" ? "critical" : "warning"]} ${a.alert}`)));
    showTip(ev.clientX, ev.clientY, rows);
  });
  hit.addEventListener("mouseleave", () => { hover.setAttribute("visibility", "hidden"); hideTip(); });
  hit.addEventListener("click", (ev) => setCursor(tOf(idxAt(ev))));
  box.append(root);
  updateChartCursor(c);
}

function updateChartCursor(c) {
  if (!c.x) return;
  const i = Math.max(0, Math.min(c.n - 1, c.iOf(state.cursor)));
  const xx = c.x(i);
  c.cursorLine.setAttribute("x1", xx); c.cursorLine.setAttribute("x2", xx);
  // Live readout at the cursor for up to two series; busier charts rely on
  // the legend, tooltip and table view instead.
  if (c.series.length > 2) { c.now.replaceChildren(); return; }
  c.now.replaceChildren(...c.series.flatMap((s, k) => [k ? " \u00B7 " : "",
    c.series.length > 1 ? `${s.label} ` : "", el("b", { text: fmtValue(s.values[i], c.panel.unit) })]));
}

// ---------- banner / stats ----------
function renderBanner() {
  const d = state.data, t = state.cursor;
  const firing = d.alerts.filter((a) => a.start <= t && t <= a.end);
  const b = $("#banner");
  if (!firing.length) {
    b.replaceChildren(el("span", { class: "ok-chip" }, el("span", { class: "dot" }), `No alerts firing at ${fmtClock(t)}`));
    return;
  }
  firing.sort((a, z) => (a.severity === z.severity ? 0 : a.severity === "critical" ? -1 : 1));
  b.replaceChildren(...firing.map((a) => {
    const lbl = Object.entries(a.labels).map(([k, v]) => `${k}=${v}`).join(" ");
    const lvl = a.severity === "critical" ? "critical" : "warning";
    return el("span", { class: "alert-chip", title: a.summary },
      el("span", { class: `sev ${lvl}` }, STATUS_ICON[lvl], a.severity === "critical" ? "Critical" : "Warning"),
      el("b", { text: a.alert }), lbl ? el("span", { class: "meta", text: lbl }) : null);
  }));
}

function renderStats() {
  const d = state.data;
  $("#stats").replaceChildren(...(d.stats || []).map((s) => el("div", { class: "stat" },
    el("div", { class: "label", text: s.label }),
    el("div", { class: "value", text: typeof s.value === "number" ? s.value.toLocaleString("en-US") : s.value }),
    s.note ? el("div", { class: "note", text: s.note }) : null)));
}

// ---------- topology ----------
function rampColor(ramp, frac) {
  const r = isDark() ? [...ramp].reverse() : ramp;
  const f = Math.max(0, Math.min(1, frac));
  return r[Math.min(r.length - 1, Math.round(f * (r.length - 1)))];
}
function cap(w) { return w[0].toUpperCase() + w.slice(1); }
function cellNoun(meta) { return meta.cell_noun || "cell"; }
function renderTopoControls() {
  const topo = state.data.topology;
  const modes = topo.meta.modes || [];
  state.mode = state.mode || (modes[0] && modes[0].id);
  $("#topo-modes").replaceChildren(...modes.map((mo) => el("button", {
    class: "seg", type: "button", "aria-pressed": String(mo.id === state.mode), text: mo.label,
    onclick: () => { state.mode = mo.id; renderTopoControls(); renderTopology(); },
  })));
  const mode = modes.find((x) => x.id === state.mode);
  const legend = $("#topo-legend");
  legend.replaceChildren();
  if (mode.kind === "sequential") {
    const ramp = mode.ramp === "orange" ? ORANGE : BLUE;
    const stops = (isDark() ? [...ramp].reverse() : ramp).join(",");
    legend.append(el("span", { class: "ramp" }, el("span", { text: fmtTopo(mode.min, mode) }),
      el("span", { class: "bar", style: `background:linear-gradient(90deg,${stops})` }),
      el("span", { text: fmtTopo(mode.max, mode) })));
    if (mode.mark != null) legend.append(el("span", { text: `▲ marks ${cellNoun(topo.meta)}s at or above ${fmtTopo(mode.mark, mode)} (${mode.mark_label})` }));
  } else {
    (mode.categories || []).forEach((c, i) => legend.append(el("span", { class: "cat-key" },
      el("i", { style: `background:${seriesColor(i)}` }), c)));
    legend.append(el("span", { class: "cat-key" }, el("i", { style: "background:var(--idle-cell);outline:1px solid var(--border)" }), "idle"));
    legend.append(el("span", { text: `Hover a ${cellNoun(topo.meta)} to outline every ${cellNoun(topo.meta)} in the same ${topo.meta.tag_noun || "group"}.` }));
  }
  const st = topo.meta.statuses || {};
  for (const [, s] of Object.entries(st)) {
    if (s.level === "good") continue;
    legend.append(el("span", { class: "status-key" }, el("span", { class: `status-chip ${s.level}` }, STATUS_ICON[s.level], s.label)));
  }
}
function fmtTopo(v, mode) {
  if (v == null) return "–";
  if (mode.format === "percent") return `${Math.round(v * 100)}%`;
  if (mode.format === "celsius") return `${Math.round(v)} °C`;
  return String(v);
}
function frameAt(t) {
  const frames = state.data.topology.frames;
  let lo = 0, hi = frames.length - 1;
  while (lo < hi) { const mid = (lo + hi + 1) >> 1; if (frames[mid].t <= t) lo = mid; else hi = mid - 1; }
  return frames[lo];
}
function buildTopology() {
  const topo = state.data.topology;
  const root = $("#topology");
  root.replaceChildren();
  const sections = new Map();
  topo.groups.forEach((g, gi) => {
    const key = g.section || "";
    if (!sections.has(key)) sections.set(key, []);
    sections.get(key).push([g, gi]);
  });
  let cellBase = 0;
  const offsets = topo.groups.map((g) => { const o = cellBase; cellBase += g.cells.length; return o; });
  state.topoNodes = [];
  for (const [name, groups] of sections) {
    const rack = el("div", { class: "rack" }, el("div", { class: "rack-label", text: name }));
    for (const [g, gi] of groups) {
      const head = el("div", { class: "node-head" }, el("span", { class: "name", text: g.label, title: g.label }));
      const cells = el("div", { class: "cells" });
      const node = el("div", { class: "node" }, head, cells);
      const cellEls = g.cells.map((cid, ci) => {
        const c = el("div", { class: "cell", "data-cell": offsets[gi] + ci });
        c.addEventListener("mousemove", (ev) => cellTip(ev, g, gi, ci, offsets[gi] + ci));
        c.addEventListener("mouseleave", () => { hideTip(); state.hlTag = -1; paintTopology(); });
        cells.append(c);
        return c;
      });
      state.topoNodes.push({ g, gi, node, head, cellEls, offset: offsets[gi] });
      rack.append(node);
    }
    root.append(rack);
  }
}
function cellTip(ev, g, gi, ci, flat) {
  const topo = state.data.topology;
  const f = frameAt(state.cursor);
  const status = f.status[gi];
  const meta = topo.meta;
  const rows = [el("div", { class: "tt-title", text: `${g.id} · ${meta.cell_noun || "cell"} ${ci}` })];
  if (status === "down") rows.push(ttRow("Status", "Down (no data)"));
  else {
    for (const mo of meta.modes) {
      if (mo.kind !== "sequential") continue;
      const v = f.values[mo.value] ? f.values[mo.value][flat] : null;
      let txt = fmtTopo(v, mo);
      if (mo.mark != null && v != null && v >= mo.mark) txt += ` (${mo.mark_label})`;
      rows.push(ttRow(mo.label, txt));
    }
    if (f.values.mem) rows.push(ttRow("Memory", fmtTopo(f.values.mem[flat], { format: "percent" })));
    const tag = f.tag[flat];
    if (topo.tags.length) rows.push(ttRow(cap(meta.tag_noun || "group"), tag >= 0 ? topo.tags[tag] : "idle"));
    const cat = f.category[flat];
    if (cat >= 0) rows.push(ttRow(cap(meta.category_noun || "category"), topo.categories[cat]));
    if (status !== "ok") rows.push(ttRow("Node", (meta.statuses[status] || {}).label || status));
  }
  showTip(ev.clientX, ev.clientY, rows);
  const tag = f.tag[flat];
  if (tag !== state.hlTag) { state.hlTag = tag; paintTopology(); }
}
function paintTopology() {
  const topo = state.data.topology;
  if (!topo || !state.topoNodes) return;
  const f = frameAt(state.cursor);
  const mode = topo.meta.modes.find((x) => x.id === state.mode);
  const catColor = {};
  (mode.categories || []).forEach((c, i) => { catColor[c] = seriesColor(i); });
  for (const n of state.topoNodes) {
    const status = f.status[n.gi];
    const st = topo.meta.statuses[status] || { level: "good" };
    n.node.classList.toggle("down", status === "down");
    const chip = n.head.querySelector(".status-chip");
    if (st.level !== "good") {
      const want = `${STATUS_ICON[st.level]}${st.label}`;
      if (!chip || chip.textContent !== want) {
        if (chip) chip.remove();
        n.head.append(el("span", { class: `status-chip ${st.level}` }, STATUS_ICON[st.level], st.label));
      }
    } else if (chip) chip.remove();
    n.cellEls.forEach((c, ci) => {
      const flat = n.offset + ci;
      c.textContent = "";
      c.classList.toggle("hl", state.hlTag >= 0 && f.tag[flat] === state.hlTag);
      if (status === "down") { c.className = "cell down"; c.style.background = ""; return; }
      c.classList.remove("down");
      if (mode.kind === "sequential") {
        const v = f.values[mode.value] ? f.values[mode.value][flat] : null;
        c.style.background = v == null ? "" : rampColor(mode.ramp === "orange" ? ORANGE : BLUE, (v - mode.min) / (mode.max - mode.min));
        if (mode.mark != null && v != null && v >= mode.mark) c.textContent = "▲";
      } else {
        const cat = f.category[flat];
        c.style.background = cat >= 0 ? (catColor[topo.categories[cat]] || "") : "";
      }
    });
  }
}
function renderTopology() { paintTopology(); }

// ---------- timeline ----------
function renderTimeline() {
  const d = state.data;
  const items = [];
  for (const e of d.events) items.push({ t: e.t, kind: e.kind, text: e.text });
  for (const a of d.alerts) {
    const lbl = Object.entries(a.labels).map(([k, v]) => `${k}=${v}`).join(" ");
    const r = d.rules.find((x) => x.name === a.alert);
    const peak = fmtValue(a.peak, a.unit || "");
    items.push({ t: a.start, kind: a.severity === "critical" ? "alert-critical" : "alert-warning",
      text: `${a.alert} fired${lbl ? ` (${lbl})` : ""} for ${fmtDuration(Math.max(60, a.end - a.start))}, peak ${peak}. ${r ? r.summary : ""}` });
  }
  items.sort((a, b) => a.t - b.t);
  const color = { fault: "var(--critical)", failure: "var(--critical)", degradation: "var(--warning)",
    mitigation: "var(--series-1)", recovery: "var(--good)", load: "var(--series-7)",
    "alert-critical": "var(--critical)", "alert-warning": "var(--warning)" };
  const label = { "alert-critical": "Alert · critical", "alert-warning": "Alert · warning" };
  state.timelineRows = items.map((it) => {
    const row = el("li", { class: "tl-row", tabindex: "0", onclick: () => setCursor(it.t),
      onkeydown: (ev) => { if (ev.key === "Enter" || ev.key === " ") { ev.preventDefault(); setCursor(it.t); } } },
      el("span", { class: "tl-time", text: fmtClock(it.t) }),
      el("span", { class: "tl-kind" }, el("i", { style: `background:${color[it.kind] || "var(--axis)"}` }),
        label[it.kind] || it.kind[0].toUpperCase() + it.kind.slice(1)),
      el("span", { text: it.text }));
    row.dataset.t = it.t;
    return row;
  });
  $("#timeline").replaceChildren(...state.timelineRows);
}
function markTimeline() {
  if (!state.timelineRows) return;
  let best = null;
  for (const r of state.timelineRows) if (+r.dataset.t <= state.cursor) best = r;
  state.timelineRows.forEach((r) => r.classList.toggle("active", r === best));
}

// ---------- traces ----------
function fmtSpan(s) {
  if (s < 1) return `${Math.round(s * 1000)} ms`;
  if (s < 60) return `${s.toFixed(s < 10 ? 2 : 1)} s`;
  return fmtDuration(s);
}
function fmtClockS(t) {
  return `${fmtClock(t)}:${String(Math.floor(t % 60)).padStart(2, "0")}`;
}
function traceLevel(status) {
  const st = (state.data.traces.meta.statuses || {})[status];
  return st ? st.level : status === "ok" ? "good" : "warning";
}
function traceChip(status) {
  const st = (state.data.traces.meta.statuses || {})[status] || { label: status };
  const lvl = traceLevel(status);
  return el("span", { class: `status-chip ${lvl === "good" ? "good" : lvl}` }, STATUS_ICON[lvl], st.label);
}
function kindIndex(kind) {
  const kinds = state.data.traces.meta.kinds || [];
  const i = kinds.findIndex((k) => k.id === kind);
  return i < 0 ? kinds.length : i;
}
function tracesInWindow() {
  const tr = state.data.traces, w = tr.meta.window_s || 1800, t = state.cursor;
  let items = tr.items.filter((x) => x.t <= t && x.t > t - w);
  if (state.traceFilter === "problems") items = items.filter((x) => traceLevel(x.status) !== "good");
  return items.reverse();
}
function renderTraceControls() {
  const opts = [["all", "All"], ["problems", "Problems only"]];
  $("#trace-filter").replaceChildren(...opts.map(([id, label]) => el("button", {
    class: "seg", type: "button", "aria-pressed": String(state.traceFilter === id), text: label,
    onclick: () => { state.traceFilter = id; renderTraceControls(); renderTraces(); },
  })));
  const m = state.data.traces.meta;
  const legend = $("#trace-legend");
  legend.replaceChildren(...(m.kinds || []).map((k, i) => el("span", { class: "cat-key" },
    el("i", { style: `background:${seriesColor(i)}` }), k.label)));
  for (const [, s] of Object.entries(m.statuses || {})) {
    if (s.level === "good") continue;
    legend.append(el("span", { class: "status-key" }, el("span", { class: `status-chip ${s.level}` }, STATUS_ICON[s.level], s.label)));
  }
}
function renderTraces() {
  const tr = state.data.traces;
  if (!tr) return;
  const noun = tr.meta.noun || "trace";
  const items = tracesInWindow();
  // a trace named in the link waits until the cursor's window contains it
  if (state.pendingTrace && items.find((x) => x.id === state.pendingTrace)) {
    state.traceId = state.pendingTrace;
    state.traceChosen = true;
    state.pendingTrace = null;
  }
  if (!items.find((x) => x.id === state.traceId)) {
    const first = items.find((x) => traceLevel(x.status) !== "good") || items[0];
    state.traceId = first ? first.id : null;
    state.traceChosen = false;
  }
  const w = tr.meta.window_s || 1800;
  const list = $("#trace-list");
  list.replaceChildren(el("div", { class: "trace-list-head",
    text: `${items.length} sampled ${noun}${items.length === 1 ? "" : "s"} in the ${fmtDuration(w)} before ${fmtClock(state.cursor)}` }));
  for (const x of items) {
    const row = el("button", { class: "trace-row", type: "button", "aria-pressed": String(x.id === state.traceId),
      onclick: () => { state.traceId = x.id; state.traceChosen = true; state.pendingTrace = null; renderTraces(); writeHash(); } },
      el("span", { class: "tr-time", text: fmtClockS(x.t) }),
      el("span", { class: "tr-name", text: x.name }),
      el("span", { class: "tr-dur", text: fmtSpan(x.duration) }),
      traceLevel(x.status) === "good" ? el("span") : traceChip(x.status));
    list.append(row);
  }
  if (!items.length) list.append(el("p", { class: "desc", text: state.traceFilter === "problems" ? `No problem ${noun}s in this window.` : `No ${noun}s sampled in this window.` }));
  const sel = tr.items.find((x) => x.id === state.traceId);
  renderWaterfall(sel);
}
function renderWaterfall(x) {
  const box = $("#trace-detail");
  if (!x) { box.replaceChildren(el("p", { class: "desc", text: "Select a trace to see its spans." })); return; }
  const byId = new Map(x.spans.map((s) => [s.id, s]));
  const depth = (s) => { let d = 0, p = s.parent; while (p && byId.has(p) && d < 12) { d++; p = byId.get(p).parent; } return d; };
  const total = Math.max(x.duration, 1e-3);
  const head = el("div", { class: "card-head" },
    el("h3", { text: x.name }),
    el("span", { class: "now" }, `${fmtClockS(x.t)} · `, el("b", { text: fmtSpan(x.duration) }), ` · ${(x.span_count ?? x.spans.length) > x.spans.length ? `${x.spans.length} of ${x.span_count}` : x.spans.length} spans `, traceChip(x.status)));
  const attrs = el("div", { class: "trace-attrs" }, ...Object.entries(x.attrs || {}).map(([k, v]) =>
    el("span", {}, `${k} `, el("b", { text: String(v) }))));
  const ticks = el("div", { class: "wf-axis" });
  for (let i = 0; i <= 4; i++) ticks.append(el("span", { style: `left:${i * 25}%`, text: fmtSpan(total * i / 4) }));
  const rows = x.spans.map((s) => {
    const lvl = traceLevel(s.status);
    const left = (s.start / total) * 100, width = Math.max((s.duration / total) * 100, 0.3);
    const bar = el("span", { class: `wf-bar${lvl === "good" ? "" : " bad " + lvl}`,
      style: `left:${left}%;width:${width}%;background:${seriesColor(kindIndex(s.kind))}` });
    const inside = left + width > 78;
    const lab = el("span", { class: `wf-dur${inside ? " in" : ""}`, style: inside ? `right:${Math.max(0, 100 - left - width)}%` : `left:${left + width}%`,
      text: `${fmtSpan(s.duration)}${lvl === "good" ? "" : " " + STATUS_ICON[lvl]}` });
    const row = el("div", { class: "wf-row", tabindex: "0" },
      el("span", { class: "wf-name", style: `padding-left:${depth(s) * 14}px`, title: s.name, text: s.name }),
      el("span", { class: "wf-track" }, bar, lab));
    const tipNodes = () => {
      const k = (state.data.traces.meta.kinds || []).find((q) => q.id === s.kind);
      const st = (state.data.traces.meta.statuses || {})[s.status];
      return [el("div", { class: "tt-title", text: s.name }),
        ttRow("Kind", k ? k.label : s.kind, seriesColor(kindIndex(s.kind))),
        ttRow("Starts at", `+${fmtSpan(s.start)}`), ttRow("Duration", fmtSpan(s.duration)),
        ttRow("Status", st ? st.label : s.status),
        ...Object.entries(s.attrs || {}).map(([a, v]) => ttRow(a, String(v)))];
    };
    row.addEventListener("mousemove", (ev) => showTip(ev.clientX, ev.clientY, tipNodes()));
    row.addEventListener("mouseleave", hideTip);
    row.addEventListener("focus", () => { const r = row.getBoundingClientRect(); showTip(r.left + 200, r.bottom, tipNodes()); });
    row.addEventListener("blur", hideTip);
    return row;
  });
  const det = el("details", { class: "table-view" }, el("summary", { text: "Table view" }));
  det.append(el("div", { class: "scroll" }, el("table", {},
    el("thead", {}, el("tr", {}, ...["Span", "Kind", "Start", "Duration", "Status"].map((h) => el("th", { text: h })))),
    el("tbody", {}, ...x.spans.map((s) => el("tr", {}, el("td", { text: s.name }), el("td", { text: s.kind }),
      el("td", { text: `+${fmtSpan(s.start)}` }), el("td", { text: fmtSpan(s.duration) }), el("td", { text: s.status })))))));
  box.replaceChildren(head, attrs, el("div", { class: "wf" }, el("div", { class: "wf-row wf-axis-row" }, el("span"), ticks), ...rows), det);
}
function writeHash() {
  // a linked trace not reached yet stays in the URL, so a refresh keeps it
  const id = state.pendingTrace || (state.traceChosen ? state.traceId : null);
  const tr = id ? `&trace=${encodeURIComponent(id)}` : "";
  history.replaceState(null, "", `#t=${Math.round(state.cursor)}${tr}`);
}

// ---------- measured ----------
function renderMeasured() {
  const m = state.data.measured;
  const rows = [];
  const group = (name) => rows.push(el("tr", { class: "group" }, el("td", { colspan: "2", text: name })));
  const kv = (k, v) => rows.push(el("tr", {}, el("td", { text: k }), el("td", { text: v })));
  group("This build's simulation run");
  kv("Simulated time", fmtDuration(m.run.simulated_seconds));
  kv("Scrapes (10 s interval)", m.run.scrapes.toLocaleString("en-US"));
  kv("Samples ingested", m.run.samples_ingested.toLocaleString("en-US"));
  kv("Samples dropped by cap", m.run.samples_dropped.toLocaleString("en-US"));
  kv("Stored series", m.tsdb.series.toLocaleString("en-US"));
  kv("Points held (all tiers)", m.tsdb.points_stored.toLocaleString("en-US"));
  if (m.ingest_bench) {
    group("Ingestion benchmark (storage only)");
    kv("Samples / second", m.ingest_bench.samples_per_second.toLocaleString("en-US"));
  }
  if (m.query_bench) {
    group("Query latency (every panel + alert query)");
    for (const [name, q] of Object.entries(m.query_bench)) {
      const nice = name === "full_range_60s_step" ? "Full range, 60 s step" : "Last hour, 10 s step";
      kv(`${nice}: p50 / p99`, `${q.p50_ms} / ${q.p99_ms} ms`);
    }
  }
  $("#measured").replaceChildren(el("h3", { text: "Measured numbers" }),
    el("p", { class: "desc", text: "Single-threaded CPython, measured on the machine that built this page." }),
    el("table", { class: "kv" }, el("tbody", {}, ...rows)));
}

// ---------- cursor / playback ----------
function setCursor(t) {
  const d = state.data;
  state.cursor = Math.max(d.meta.start, Math.min(d.meta.end, t));
  $("#cursor").value = state.cursor;
  $("#cursor-label").value = fmtClock(state.cursor);
  $("#cursor-label").textContent = fmtClock(state.cursor);
  renderBanner();
  state.charts.forEach((c) => c.update());
  paintTopology();
  markTimeline();
  renderTraces();
  writeHash();
}
function togglePlay() {
  const btn = $("#play");
  if (state.playing) { clearInterval(state.playing); state.playing = null; btn.textContent = "Play"; return; }
  if (state.cursor >= state.data.meta.end) setCursor(state.data.meta.start);
  btn.textContent = "Pause";
  state.playing = setInterval(() => {
    if (state.cursor >= state.data.meta.end) { togglePlay(); return; }
    setCursor(state.cursor + 300);
  }, 120);
}

// ---------- boot ----------
function renderAll() {
  state.charts.forEach((c) => c.render());
  if (state.data.topology) { renderTopoControls(); paintTopology(); }
  if (state.data.traces) { renderTraceControls(); renderTraces(); }
}
function init(d) {
  state.data = d;
  document.title = `${d.meta.title} · ${d.meta.scenario.name}`;
  $("#title").textContent = d.meta.title;
  $("#tagline").textContent = d.meta.tagline;
  const prov = $("#provenance");
  prov.replaceChildren(
    el("strong", { text: "Independent project, simulated data." }),
    ` Scenario "${d.meta.scenario.name}": ${d.meta.scenario.description} Seed ${d.meta.seed}, scrape every ${d.meta.scrape_interval_s} s, built ${d.meta.built} with factory core v${d.meta.core_version}.`);
  renderStats();
  const golden = $("#golden");
  for (const p of d.panels.filter((p) => ["throughput", "latency", "saturation", "errors"].includes(p.signal))) {
    makeChart(golden, p, { height: 220, alertPanel: p.signal });
  }
  const br = $("#breakdowns");
  for (const p of d.panels.filter((p) => p.signal === "breakdown")) makeChart(br, p, { height: 170, alertPanel: p.id });
  const ing = $("#ingestion");
  for (const p of d.panels.filter((p) => p.signal === "ingestion")) makeChart(ing, p, { height: 170, alertPanel: "ingestion" });
  renderMeasured();
  renderTimeline();
  if (d.topology) { buildTopology(); renderTopoControls(); }
  if (d.traces && d.traces.items.length) {
    const m = d.traces.meta;
    $("#traces-section").hidden = false;
    $("#h-traces").textContent = m.title || "Traces";
    const noun = m.noun || "trace", n = (v) => v.toLocaleString("en-US");
    const tp = d.traces, problems = tp.problems ?? 0, kept = tp.problems_kept ?? problems;
    const how = problems > kept
      ? `Sampled: ${n(problems)} ${noun}s had a problem, more than the page holds, so it keeps an even sample of ${n(kept)} of them across the run`
      : `Sampled: every ${noun} with a problem${tp.items.length > kept ? ", plus an even sample of the rest" : ""}`;
    $("#trace-note").textContent = `${m.description ? m.description + " " : ""}${how} (${n(tp.items.length)} of ${n(tp.sampled)} kept). The list follows the time cursor; hover a span for details.`;
    state.traceFilter = "all";
    const fromTrace = /trace=([^&]+)/.exec(location.hash);
    // a linked trace that isn't in the sample can never be reached: ignore it
    if (fromTrace && d.traces.items.some((x) => x.id === decodeURIComponent(fromTrace[1])))
      state.pendingTrace = decodeURIComponent(fromTrace[1]);
    renderTraceControls();
  } else d.traces = null;
  const slider = $("#cursor");
  slider.min = d.meta.start; slider.max = d.meta.end;
  slider.addEventListener("input", () => setCursor(+slider.value));
  $("#play").addEventListener("click", togglePlay);
  $("#footer").replaceChildren(el("p", {},
    "Built from one reusable observability core (simulator, cardinality-capped ingestion, tiered ring-buffer storage, PromQL-subset queries, alerting, static export) plus a domain adapter. ",
    "All data is synthetic, generated by a deterministic simulator. Not affiliated with any company."));

  renderAll();
  const fromHash = /t=(\d+)/.exec(location.hash);
  const firstCritical = d.alerts.find((a) => a.severity === "critical");
  setCursor(fromHash ? +fromHash[1] : firstCritical ? firstCritical.start + 600 : d.meta.end);

  window.addEventListener("hashchange", () => {
    const m = /t=(\d+)/.exec(location.hash);
    const tr = /trace=([^&]+)/.exec(location.hash);
    if (tr && d.traces && decodeURIComponent(tr[1]) !== state.traceId
        && d.traces.items.some((x) => x.id === decodeURIComponent(tr[1]))) state.pendingTrace = decodeURIComponent(tr[1]);
    if (m && +m[1] !== Math.round(state.cursor)) setCursor(+m[1]);
    else if (state.pendingTrace) renderTraces();
  });
  let rt;
  new ResizeObserver(() => { clearTimeout(rt); rt = setTimeout(() => state.charts.forEach((c) => c.render()), 80); }).observe($("main"));
  const themeBtn = $("#theme-toggle");
  const syncThemeLabel = () => { themeBtn.textContent = isDark() ? "Light mode" : "Dark mode"; };
  themeBtn.addEventListener("click", () => {
    document.documentElement.setAttribute("data-theme", isDark() ? "light" : "dark");
    syncThemeLabel(); renderAll();
  });
  matchMedia("(prefers-color-scheme: dark)").addEventListener("change", () => { syncThemeLabel(); renderAll(); });
  syncThemeLabel();
}

fetch("data.json").then((r) => {
  if (!r.ok) throw new Error(`data.json: HTTP ${r.status}`);
  return r.json();
}).then(init).catch((err) => {
  $("#title").textContent = "Could not load data.json";
  $("#tagline").textContent = `${err.message}. Serve this folder over HTTP (python -m http.server) rather than opening the file directly.`;
});
