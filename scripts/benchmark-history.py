#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Parse benchmark history from benchmarks.md and generate an interactive HTML
chart and a static PNG image (requires matplotlib).

All benchmarked commands are plotted in a single diagram with per-command
visibility toggles, a log/linear Y-axis switch with dynamic rescaling, PR/issue
note markers, and a divider at each benchmark host change.

Usage:
    python3 scripts/benchmark-history.py [output.html] [benchmarks.md]

Output:
    <output.html>          interactive chart
    <output.png>           static chart for embedding (sibling of the HTML file)
"""

import argparse
import json
import re
import sys
from datetime import datetime, timezone
from pathlib import Path

REPO = "hangxie/parquet-tools"
# First release measured on each host, oldest first; keep in step with "Benchmark Hosts" in benchmarks.md.
FIRST_HOST = "Ubuntu i7"
HOST_CHANGES = [
    ("v1.49.2", "M3 Mac"),
    ("v1.58.6", "Debian i7"),
]

COMMAND_COLORS = {
    "cat": "#2563eb",
    "merge": "#dc2626",
    "meta": "#16a34a",
    "row-count": "#d97706",
    "schema": "#9333ea",
    "size": "#0891b2",
    "version": "#db2777",
}
FALLBACK_COLORS = [
    "#4f46e5", "#0d9488", "#ea580c", "#65a30d", "#be123c", "#475569",
]

_NOTE_RE = re.compile(r"\[note\]\(([^)]+)\)")
_SUP_RE = re.compile(r"<sup.*$", re.IGNORECASE)
_SEMVER_RE = re.compile(r"^v(\d+)\.(\d+)\.(\d+)$")


# ---------------------------------------------------------------------------
# Parsing benchmarks.md
# ---------------------------------------------------------------------------

def _clean_cell(cell):
    notes = _NOTE_RE.findall(cell)
    return _SUP_RE.sub("", cell).strip(), (notes[0] if notes else None)


def parse_benchmarks(md_path):
    """Parse benchmarks.md into (commands, rows) ordered oldest to newest."""
    path = Path(md_path)
    if not path.exists():
        print(f"Benchmarks file not found: {md_path}", file=sys.stderr)
        sys.exit(1)

    commands = None
    rows = []

    with open(path, encoding="utf-8") as f:
        for line in f:
            if not line.startswith("|"):
                continue
            cells = [c.strip() for c in line.strip().strip("|").split("|")]
            if not cells:
                continue

            first_clean = cells[0].replace("*", "").strip()
            if first_clean == "Tag":
                if commands is None:
                    commands = [c.replace("*", "").strip() for c in cells[1:]]
                continue
            if first_clean.startswith("---"):
                continue
            if commands is None or len(cells) < len(commands) + 1:
                continue

            tag, tag_note = _clean_cell(cells[0])
            if not tag or tag == "HEAD":
                continue

            values, notes = {}, {}
            for cmd, raw in zip(commands, cells[1:]):
                val_str, note_url = _clean_cell(raw)
                if note_url:
                    notes[cmd] = note_url
                values[cmd] = None if (not val_str or val_str.upper() == "N/A") else float(val_str)

            rows.append({"tag": tag, "tag_note": tag_note, "values": values, "notes": notes})

    if not commands or not rows:
        print(f"No benchmark data found in {md_path}", file=sys.stderr)
        sys.exit(1)

    rows.reverse()  # benchmarks.md is newest-first; chart runs chronologically
    return commands, rows


def color_for(cmd, index):
    return COMMAND_COLORS.get(cmd, FALLBACK_COLORS[index % len(FALLBACK_COLORS)])


def pick_x_ticks(tags):
    """Select well-spaced X-axis tick indices favoring vX.Y0.0 milestones."""
    n = len(tags)
    if n <= 1:
        return [0] if n == 1 else []

    min_gap = max(1, int(n * 0.08))
    ticks = [0]
    for i, tag in enumerate(tags[1:], start=1):
        m = _SEMVER_RE.match(tag)
        if m and int(m.group(2)) % 10 == 0 and int(m.group(3)) == 0:
            if i - ticks[-1] >= min_gap:
                ticks.append(i)

    if len(ticks) < 3:
        step = max(1, round((n - 1) / min(6, n - 1)))
        ticks = list(range(0, n, step))

    if (n - 1) - ticks[-1] >= min_gap:
        ticks.append(n - 1)
    return ticks


def host_changes(tags):
    """Locate the host changes that have releases on both sides."""
    return [
        {"idx": tags.index(tag), "label": f"{host} ({tag})"}
        for tag, host in HOST_CHANGES
        if tag in tags[1:]
    ]


# ---------------------------------------------------------------------------
# HTML generation
# ---------------------------------------------------------------------------

_HTML_TEMPLATE = r"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>Benchmark History — __REPO__</title>
<style>
html { min-height: 100%; }
body {
  font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
  margin: 0; min-height: 100vh; background: #fff; color: #333;
}
.chart-page {
  box-sizing: border-box; min-height: 100vh; padding: clamp(12px, 2.5vw, 32px);
  display: flex; flex-direction: column; justify-content: center; gap: 10px;
}
h2, .controls, p.meta { width: min(100%, 175vh); margin: 0 auto; }
h2 { font-size: 16px; font-weight: 600; }
.controls { display: flex; flex-wrap: wrap; align-items: center; justify-content: space-between; gap: 8px; }
.series-bar, .action-bar { display: flex; flex-wrap: wrap; align-items: center; gap: 6px; }
button.pill {
  display: inline-flex; align-items: center; gap: 6px; padding: 4px 10px;
  border-radius: 999px; border: 1px solid #d1d5db; background: #fff; color: #334155;
  font: inherit; font-size: 12px; font-weight: 500; cursor: pointer; user-select: none;
  transition: opacity .15s, border-color .15s, background .15s;
}
button.pill:hover { background: #f8fafc; }
button.pill[aria-pressed="false"] { opacity: 0.42; text-decoration: line-through; }
.swatch { width: 9px; height: 9px; border-radius: 50%; flex-shrink: 0; }
.btn-group { display: inline-flex; border: 1px solid #d1d5db; border-radius: 6px; overflow: hidden; }
.btn-group button, button.small {
  border: 0; background: #fff; color: #475569; font: inherit; font-size: 12px;
  padding: 4px 9px; cursor: pointer;
}
.btn-group button + button { border-left: 1px solid #d1d5db; }
.btn-group button[aria-pressed="true"] { background: #1e293b; color: #fff; }
button.small { border: 1px solid #e2e8f0; border-radius: 6px; color: #64748b; }
button.small:hover, .btn-group button:not([aria-pressed="true"]):hover { background: #f1f5f9; }
.chart { display: block; width: min(100%, 175vh); height: auto; margin: 0 auto; }
.note-dot { cursor: pointer; }
#tip {
  position: fixed; background: #1e293b; color: #f8fafc; padding: 7px 11px;
  border-radius: 6px; font-size: 12px; line-height: 1.45; pointer-events: none;
  display: none; white-space: nowrap; box-shadow: 0 2px 10px rgba(0,0,0,.28); z-index: 10;
}
#tip .tip-head { font-weight: 600; margin-bottom: 4px; padding-bottom: 3px; border-bottom: 1px solid rgba(255,255,255,.15); }
#tip .tip-row { display: flex; align-items: center; justify-content: space-between; gap: 14px; }
#tip .tip-name { display: inline-flex; align-items: center; gap: 6px; }
#tip .tip-val { font-variant-numeric: tabular-nums; }
#tip .tip-note { color: #93c5fd; margin-left: 5px; font-size: 11px; }
p.meta { font-size: 11px; color: #999; }
@media (max-width: 640px) { .chart-page { justify-content: flex-start; } }
</style>
</head>
<body>
<main class="chart-page">
<h2>__REPO__ — Benchmark History</h2>
<div class="controls">
  <div class="series-bar" id="series-bar" role="group" aria-label="Commands"></div>
  <div class="action-bar">
    <button type="button" class="small" id="btn-all">All</button>
    <button type="button" class="small" id="btn-none">None</button>
    <div class="btn-group" role="group" aria-label="Y-axis scale">
      <button type="button" id="scale-log" aria-pressed="true">Log</button>
      <button type="button" id="scale-linear" aria-pressed="false">Linear</button>
    </div>
  </div>
</div>
<div id="tip"></div>
<svg class="chart" id="chart" viewBox="0 0 __W__ __H__" role="img" aria-labelledby="chart-title chart-desc">
  <title id="chart-title">__REPO__ benchmark history</title>
  <desc id="chart-desc">Command benchmark durations (ms/op) from __FIRST_TAG__ to __LAST_TAG__.</desc>
</svg>
<p class="meta">Updated __TODAY__ &middot; __FIRST_TAG__ &ndash; __LAST_TAG__ (__COUNT__ releases) &middot; ms/op (lower is better) &middot; click command to toggle, double-click to isolate, click circled points for PR/issue notes</p>
</main>
<script>
const DATA = __DATA__;
const W = __W__, H = __H__, ML = 72, MR = 26, MT = 28, MB = 50;
const CW = W - ML - MR, CH = H - MT - MB;
const NS = "http://www.w3.org/2000/svg";

const svg = document.getElementById("chart");
const tip = document.getElementById("tip");
const bar = document.getElementById("series-bar");
const btnLog = document.getElementById("scale-log");
const btnLin = document.getElementById("scale-linear");

let scale = "log";
const enabled = new Set(DATA.series.map(s => s.name));
let currentYp = null, hoverLine = null, hoverDots = null;

function el(tag, attrs, parent) {
  const node = document.createElementNS(NS, tag);
  for (const [k, v] of Object.entries(attrs || {})) node.setAttribute(k, v);
  if (parent) parent.appendChild(node);
  return node;
}

function xPos(i) { return ML + (i / Math.max(1, DATA.tags.length - 1)) * CW; }

function shortRef(url) {
  const m = url && url.match(/\/(pull|issues)\/(\d+)/);
  return m ? (m[1] === "pull" ? "PR #" : "#") + m[2] : "note";
}

function fmtVal(s, v) {
  if (v === null || v === undefined) return "N/A";
  return (s.int ? Math.round(v).toLocaleString("en-US") : v.toFixed(3)) + " ms";
}

function fmtTick(v) {
  if (v === 0) return "0";
  if (v >= 1000) return Math.round(v).toLocaleString("en-US");
  return Number(v.toPrecision(v >= 1 ? 4 : 3)).toString();
}

function niceLinear(maxV) {
  if (maxV <= 0) return { min: 0, max: 1, ticks: [0, 0.5, 1] };
  const rough = maxV / 5;
  const pow = Math.pow(10, Math.floor(Math.log10(rough)));
  const frac = rough / pow;
  const step = (frac <= 1 ? 1 : frac <= 2 ? 2 : frac <= 5 ? 5 : 10) * pow;
  const top = Math.ceil((maxV * 1.05) / step) * step;
  const ticks = [];
  for (let v = 0; v <= top + step * 1e-6; v += step) ticks.push(Number(v.toPrecision(8)));
  return { min: 0, max: top, ticks };
}

function niceLog(minV, maxV) {
  const loExp = Math.floor(Math.log10(minV));
  const rawHi = Math.ceil(Math.log10(maxV));
  const hiExp = rawHi === loExp ? loExp + 1 : rawHi;
  const mults = (hiExp - loExp) <= 2 ? [1, 2, 5] : [1];
  const ticks = [];
  for (let e = loExp; e <= hiExp; e++) {
    const base = Math.pow(10, e);
    for (const m of mults) {
      const v = Number((m * base).toPrecision(6));
      if (v >= Math.pow(10, loExp) * 0.999 && v <= Math.pow(10, hiExp) * 1.001) ticks.push(v);
    }
  }
  return { min: loExp, max: hiExp, ticks };
}

function buildControls() {
  bar.textContent = "";
  for (const s of DATA.series) {
    const btn = document.createElement("button");
    btn.type = "button";
    btn.className = "pill";
    btn.dataset.cmd = s.name;
    btn.setAttribute("aria-pressed", "true");
    btn.style.borderColor = s.color + "55";
    const dot = document.createElement("span");
    dot.className = "swatch";
    dot.style.background = s.color;
    btn.append(dot, document.createTextNode(s.name));
    btn.addEventListener("click", () => {
      if (enabled.has(s.name)) enabled.delete(s.name); else enabled.add(s.name);
      syncButtons(); render();
    });
    btn.addEventListener("dblclick", e => {
      e.preventDefault();
      if (enabled.size === 1 && enabled.has(s.name)) DATA.series.forEach(x => enabled.add(x.name));
      else { enabled.clear(); enabled.add(s.name); }
      syncButtons(); render();
    });
    bar.appendChild(btn);
  }
}

function syncButtons() {
  for (const btn of bar.querySelectorAll("button.pill")) {
    btn.setAttribute("aria-pressed", String(enabled.has(btn.dataset.cmd)));
  }
  btnLog.setAttribute("aria-pressed", String(scale === "log"));
  btnLin.setAttribute("aria-pressed", String(scale === "linear"));
}

function render() {
  while (svg.children.length > 2) svg.removeChild(svg.lastChild);

  const active = DATA.series.filter(s => enabled.has(s.name));
  const vals = [];
  for (const s of active) {
    for (const v of s.values) if (v !== null && (scale === "linear" || v > 0)) vals.push(v);
  }

  const gGrid = el("g", null, svg);
  const gAxes = el("g", null, svg);
  el("line", { x1: ML, y1: MT, x2: ML, y2: MT + CH, stroke: "#ddd", "stroke-width": 1 }, gAxes);
  el("line", { x1: ML, y1: MT + CH, x2: ML + CW, y2: MT + CH, stroke: "#ddd", "stroke-width": 1 }, gAxes);
  el("text", {
    x: 15, y: MT + CH / 2, "text-anchor": "middle", "font-size": 12, fill: "#999",
    transform: `rotate(-90,15,${MT + CH / 2})`,
  }, gAxes).textContent = scale === "log" ? "ms / op (log)" : "ms / op";

  for (const idx of DATA.xTicks) {
    const x = xPos(idx);
    if (idx > 0) {
      el("line", {
        x1: x.toFixed(1), y1: MT, x2: x.toFixed(1), y2: MT + CH,
        stroke: "#eee", "stroke-width": 1, "stroke-dasharray": "3,3",
      }, gGrid);
    }
    el("text", {
      x: x.toFixed(1), y: MT + CH + 20, "text-anchor": "middle", "font-size": 11, fill: "#999",
    }, gAxes).textContent = DATA.tags[idx];
  }

  if (!vals.length) {
    currentYp = null;
    el("text", {
      x: ML + CW / 2, y: MT + CH / 2, "text-anchor": "middle", "font-size": 14, fill: "#94a3b8",
    }, svg).textContent = "Select at least one command above";
    return;
  }

  let yPos, ticks;
  if (scale === "log") {
    const axis = niceLog(Math.min(...vals), Math.max(...vals));
    ticks = axis.ticks;
    yPos = v => MT + CH - ((Math.log10(v) - axis.min) / (axis.max - axis.min)) * CH;
  } else {
    const axis = niceLinear(Math.max(...vals));
    ticks = axis.ticks;
    yPos = v => MT + CH - (v / axis.max) * CH;
  }
  currentYp = yPos;

  for (const tv of ticks) {
    const y = yPos(tv);
    el("line", { x1: ML, y1: y.toFixed(1), x2: ML + CW, y2: y.toFixed(1), stroke: "#eee", "stroke-width": 1 }, gGrid);
    el("text", {
      x: ML - 8, y: y.toFixed(1), "text-anchor": "end",
      "dominant-baseline": "middle", "font-size": 11, fill: "#999",
    }, gAxes).textContent = fmtTick(tv);
  }

  DATA.hostChanges.forEach((change, n) => {
    const hx = (xPos(change.idx - 1) + xPos(change.idx)) / 2;
    const label = (x, anchor, text) => {
      // One row per change, so labels of neighboring hosts cannot overlap.
      el("text", {
        x: x.toFixed(1), y: MT + 12 + n * 13, "text-anchor": anchor, "font-size": 10, fill: "#64748b",
      }, gGrid).textContent = text;
    };
    el("line", {
      x1: hx.toFixed(1), y1: MT, x2: hx.toFixed(1), y2: MT + CH,
      stroke: "#94a3b8", "stroke-width": 1.2, "stroke-dasharray": "5,4",
    }, gGrid);
    if (n === 0) label(hx - 5, "end", DATA.firstHost + " \u2190");
    // A recent change sits too close to the right edge for its label.
    if (ML + CW - hx > 120) label(hx + 5, "start", "\u2192 " + change.label);
    else label(hx - 5, "end", change.label + " \u2192");
  });

  // Break polylines at N/A and across incompatible host-change boundaries.
  const hostStarts = new Set(DATA.hostChanges.map(c => c.idx));
  const gLines = el("g", null, svg);
  const gNotes = el("g", null, svg);
  for (const s of active) {
    let seg = [];
    const flush = () => {
      if (seg.length >= 2) {
        const d = "M" + seg.map(p => p[0].toFixed(1) + "," + p[1].toFixed(1)).join(" L");
        el("path", {
          d, fill: "none", stroke: s.color, "stroke-width": 2.2,
          "stroke-linejoin": "round", "stroke-linecap": "round",
        }, gLines);
      } else if (seg.length === 1) {
        el("circle", { cx: seg[0][0].toFixed(1), cy: seg[0][1].toFixed(1), r: 2.2, fill: s.color }, gLines);
      }
      seg = [];
    };

    for (let i = 0; i < s.values.length; i++) {
      if (hostStarts.has(i)) flush();
      const v = s.values[i];
      if (v === null || (scale === "log" && v <= 0)) { flush(); continue; }
      seg.push([xPos(i), yPos(v)]);
    }
    flush();

    for (const [idxStr, url] of Object.entries(s.notes)) {
      const i = Number(idxStr), v = s.values[i];
      if (v === null || (scale === "log" && v <= 0)) continue;
      const dot = el("circle", {
        cx: xPos(i).toFixed(1), cy: yPos(v).toFixed(1), r: 3.4,
        fill: "#fff", stroke: s.color, "stroke-width": 1.8, class: "note-dot",
      }, gNotes);
      dot.addEventListener("click", e => { e.stopPropagation(); window.open(url, "_blank", "noopener,noreferrer"); });
    }
  }

  const gHover = el("g", { "pointer-events": "none" }, svg);
  hoverLine = el("line", {
    x1: 0, y1: MT, x2: 0, y2: MT + CH,
    stroke: "#94a3b8", "stroke-width": 1, "stroke-dasharray": "2,2", display: "none",
  }, gHover);
  hoverDots = el("g", null, gHover);

  const hit = el("rect", { x: ML, y: MT, width: CW, height: CH, fill: "transparent" }, svg);
  svg.insertBefore(hit, gNotes);

  const onMove = e => {
    if (!currentYp) return;
    const rect = svg.getBoundingClientRect();
    const vbW = svg.viewBox.baseVal.width || rect.width;
    const mx = rect.width ? (e.clientX - rect.left) * vbW / rect.width : 0;
    const span = Math.max(1, DATA.tags.length - 1);
    const idx = Math.max(0, Math.min(DATA.tags.length - 1, Math.round((mx - ML) / CW * span)));
    const x = xPos(idx);

    hoverLine.setAttribute("x1", x.toFixed(1));
    hoverLine.setAttribute("x2", x.toFixed(1));
    hoverLine.setAttribute("display", "inline");

    hoverDots.textContent = "";
    const tagNote = DATA.tagNotes[String(idx)];
    let html = `<div class="tip-head">${DATA.tags[idx]}`
      + (tagNote ? `<span class="tip-note">host change (${shortRef(tagNote)})</span>` : "") + `</div>`;

    for (const s of active) {
      const v = s.values[idx];
      if (v !== null && (scale === "linear" || v > 0)) {
        el("circle", {
          cx: x.toFixed(1), cy: currentYp(v).toFixed(1), r: 4,
          fill: s.color, stroke: "#fff", "stroke-width": 1.5,
        }, hoverDots);
      }
      const nUrl = s.notes[String(idx)];
      html += `<div class="tip-row"><span class="tip-name">`
        + `<span class="swatch" style="background:${s.color}"></span>${s.name}</span>`
        + `<span class="tip-val">${fmtVal(s, v)}`
        + (nUrl ? `<span class="tip-note">${shortRef(nUrl)}</span>` : "") + `</span></div>`;
    }

    tip.innerHTML = html;
    tip.style.display = "block";
    const tw = tip.offsetWidth, th = tip.offsetHeight;
    const left = e.clientX - tw - 16 >= 8
      ? e.clientX - tw - 16
      : Math.max(8, Math.min(window.innerWidth - tw - 8, e.clientX + 16));
    tip.style.left = left + "px";
    tip.style.top = Math.max(8, Math.min(window.innerHeight - th - 8, e.clientY - th / 2)) + "px";
  };

  hit.addEventListener("mousemove", onMove);
  gNotes.addEventListener("mousemove", onMove);
}

svg.addEventListener("mouseleave", () => {
  tip.style.display = "none";
  if (hoverLine) hoverLine.setAttribute("display", "none");
  if (hoverDots) hoverDots.textContent = "";
});
document.getElementById("btn-all").addEventListener("click", () => {
  DATA.series.forEach(s => enabled.add(s.name)); syncButtons(); render();
});
document.getElementById("btn-none").addEventListener("click", () => {
  enabled.clear(); syncButtons(); render();
});
btnLog.addEventListener("click", () => { scale = "log"; syncButtons(); render(); });
btnLin.addEventListener("click", () => { scale = "linear"; syncButtons(); render(); });

buildControls();
syncButtons();
render();
</script>
</body>
</html>
"""


def generate_html(commands, rows, output_path):
    tags = [r["tag"] for r in rows]
    series = []
    for idx, cmd in enumerate(commands):
        vals = [r["values"][cmd] for r in rows]
        series.append({
            "name": cmd,
            "color": color_for(cmd, idx),
            "values": vals,
            "notes": {str(i): r["notes"][cmd] for i, r in enumerate(rows) if cmd in r["notes"]},
            "int": all(v is None or v == int(v) for v in vals),
        })

    payload = json.dumps({
        "tags": tags,
        "tagNotes": {str(i): r["tag_note"] for i, r in enumerate(rows) if r["tag_note"]},
        "series": series,
        "xTicks": pick_x_ticks(tags),
        "firstHost": FIRST_HOST,
        "hostChanges": host_changes(tags),
    }, separators=(",", ":")).replace("</", "<\\/")

    replacements = {
        "__REPO__": REPO,
        "__DATA__": payload,
        "__W__": "900",
        "__H__": "440",
        "__TODAY__": datetime.now(timezone.utc).strftime("%Y-%m-%d"),
        "__FIRST_TAG__": tags[0],
        "__LAST_TAG__": tags[-1],
        "__COUNT__": str(len(tags)),
    }
    html = _HTML_TEMPLATE
    for k, v in replacements.items():
        html = html.replace(k, v)

    Path(output_path).parent.mkdir(parents=True, exist_ok=True)
    with open(output_path, "w", encoding="utf-8") as f:
        f.write(html)
    print(f"Generated {output_path} ({len(commands)} commands, {len(rows)} releases)")


# ---------------------------------------------------------------------------
# Static PNG generation (optional matplotlib)
# ---------------------------------------------------------------------------

def generate_png(commands, rows, output_path):
    try:
        import matplotlib
    except ImportError:
        print("matplotlib not installed, skipping PNG chart "
              "(pip install matplotlib)", file=sys.stderr)
        return
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    from matplotlib.ticker import FuncFormatter

    tags = [r["tag"] for r in rows]
    changes = host_changes(tags)
    host_starts = {c["idx"] for c in changes}
    x_ticks = pick_x_ticks(tags)

    fig, ax = plt.subplots(figsize=(9, 4.4), dpi=100)
    fig.patch.set_facecolor("white")
    ax.set_facecolor("white")

    for idx, cmd in enumerate(commands):
        xs, ys = [], []
        for i, r in enumerate(rows):
            if i in host_starts:
                xs.append(i - 0.5)
                ys.append(float("nan"))
            v = r["values"][cmd]
            xs.append(i)
            ys.append(v if (v is not None and v > 0) else float("nan"))
        color = color_for(cmd, idx)
        ax.plot(xs, ys, label=cmd, color=color, linewidth=1.8, solid_capstyle="round")
        # A line needs two points, so a release alone between gaps gets a dot.
        padded = [float("nan"), *ys, float("nan")]
        lone = [
            (x, y) for x, before, y, after in zip(xs, padded, ys, padded[2:])
            if y == y and before != before and after != after
        ]
        if lone:
            ax.plot(*zip(*lone), color=color, linestyle="none", marker="o", markersize=3)

    ax.set_yscale("log")
    ax.yaxis.set_major_formatter(FuncFormatter(
        lambda v, _: f"{int(v):,}" if v >= 1 else f"{v:g}"
    ))
    ax.grid(axis="y", color="#eeeeee", linewidth=1, linestyle="-", zorder=0)
    ax.set_xticks(x_ticks)
    ax.set_xticklabels([tags[i] for i in x_ticks])
    ax.grid(axis="x", color="#eeeeee", linewidth=1, linestyle="--", zorder=0)

    for n, change in enumerate(changes):
        hx = change["idx"] - 0.5
        # A recent change sits too close to the right edge for its label.
        fits = len(tags) - hx > len(tags) * 0.15
        ax.axvline(hx, color="#94a3b8", linewidth=1.2, linestyle="--", zorder=2)
        ax.text(
            hx + 1.5 if fits else hx - 1.5, 0.97 - n * 0.05,
            f"→ {change['label']}" if fits else f"{change['label']} →",
            transform=ax.get_xaxis_transform(),
            va="top", ha="left" if fits else "right", fontsize=7, color="#64748b",
        )

    for spine in ("top", "right"):
        ax.spines[spine].set_visible(False)
    ax.spines["left"].set_color("#dddddd")
    ax.spines["bottom"].set_color("#dddddd")
    ax.tick_params(colors="#999999", labelsize=9)
    ax.set_ylabel("ms / op (log)", color="#999999", fontsize=10)
    ax.legend(
        loc="upper center", bbox_to_anchor=(0.5, 1.13),
        ncol=len(commands), frameon=False, fontsize=9,
    )

    today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    fig.suptitle(f"{REPO} — Benchmark History", fontsize=13, fontweight="bold", color="#333333", y=0.99)
    fig.text(
        0.5, 0.01,
        f"Updated {today} · {tags[0]} – {tags[-1]} ({len(tags)} releases) · ms/op, lower is better",
        ha="center", va="bottom", fontsize=9, color="#bbbbbb",
    )

    plt.tight_layout(rect=[0, 0.04, 1, 0.90])
    plt.savefig(output_path, dpi=100, bbox_inches="tight", facecolor="white")
    plt.close(fig)
    print(f"Generated {output_path} ({len(commands)} commands, {len(rows)} releases)")


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

def main():
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "output", nargs="?", default="benchmark-history.html",
        help="output HTML file (default: benchmark-history.html)",
    )
    parser.add_argument(
        "input", nargs="?", default="benchmarks.md",
        help="input benchmarks markdown file (default: benchmarks.md)",
    )
    args = parser.parse_args()

    commands, rows = parse_benchmarks(args.input)
    generate_html(commands, rows, args.output)
    if args.output.endswith(".html"):
        generate_png(commands, rows, args.output[:-5] + ".png")


if __name__ == "__main__":
    main()
