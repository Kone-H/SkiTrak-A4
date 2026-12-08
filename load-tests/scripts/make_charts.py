#!/usr/bin/env python3
"""Draws the A3 load-test charts from a results folder, without any extra
library: writes SVG files and turns them into PNG with macOS qlmanage.

    python3 -I make_charts.py <results-folder>

Reads consumer_metrics.csv, consumer_jvm.csv, db_monitor.csv, summary.txt and
writes charts/dashboard.png (+ one PNG per chart and summary.png).
"""
import csv
import html
import os
import subprocess
import sys

OUT = sys.argv[1]
CHARTS = os.path.join(OUT, "charts")
os.makedirs(CHARTS, exist_ok=True)


def read_csv(name):
    path = os.path.join(OUT, name)
    if not os.path.exists(path):
        return []
    with open(path, errors="replace") as f:
        return list(csv.DictReader(f))


def num(r, k):
    try:
        return float(r[k])
    except (TypeError, ValueError, KeyError):
        return None


def series(rows, key, t0):
    pts = []
    for r in rows:
        t, v = num(r, "epoch"), num(r, key)
        if t is not None and v is not None and v >= 0:   # -1 = "not available"
            pts.append((t - t0, v))
    return pts


def rate(rows, key, t0):
    """per-second rate of a counter column"""
    raw = series(rows, key, t0)
    out = []
    for (ta, a), (tb, b) in zip(raw, raw[1:]):
        if tb > ta:
            out.append((tb, max(0.0, (b - a) / (tb - ta))))
    return out


COLORS = ["#2563eb", "#dc2626", "#16a34a", "#9333ea"]


def panel(x, y, w, h, title, unit, lines):
    """one line chart as an SVG fragment; lines = [(label, [(t, v)...])]"""
    s = [f'<g transform="translate({x},{y})">',
         f'<rect width="{w}" height="{h}" fill="white" stroke="#d1d5db"/>',
         f'<text x="14" y="26" font-size="18" font-weight="bold">{html.escape(title)}</text>']
    pl, pr, pt, pb = 70, 16, 64, 40
    cw, ch = w - pl - pr, h - pt - pb
    allpts = [p for _, pts in lines for p in pts]
    if not allpts:
        s.append(f'<text x="{w/2}" y="{h/2}" text-anchor="middle" fill="#6b7280">no data</text></g>')
        return "".join(s)
    tmax = max(t for t, _ in allpts) or 1
    vmax = max(v for _, v in allpts) or 1
    vmax *= 1.1
    for i in range(5):   # grid + y labels
        v = vmax * i / 4
        yy = pt + ch - ch * i / 4
        s.append(f'<line x1="{pl}" x2="{pl+cw}" y1="{yy}" y2="{yy}" stroke="#e5e7eb"/>')
        lab = f"{v/1000:.1f}k" if vmax >= 10000 else (f"{v:.0f}" if vmax >= 10 else f"{v:.2f}")
        s.append(f'<text x="{pl-6}" y="{yy+5}" font-size="13" text-anchor="end" fill="#374151">{lab}</text>')
    for i in range(5):   # x labels
        t = tmax * i / 4
        xx = pl + cw * i / 4
        s.append(f'<text x="{xx}" y="{pt+ch+20}" font-size="13" text-anchor="middle" fill="#374151">{t:.0f}s</text>')
    s.append(f'<text x="{pl+cw}" y="{h-4}" font-size="12" text-anchor="end" fill="#6b7280">elapsed time</text>')
    s.append(f'<text x="{w-14}" y="26" font-size="13" text-anchor="end" fill="#6b7280">unit: {html.escape(unit)}</text>')
    for i, (label, pts) in enumerate(lines):
        if not pts:
            continue
        c = COLORS[i % len(COLORS)]
        poly = " ".join(f"{pl + cw * t / tmax:.1f},{pt + ch - ch * v / vmax:.1f}" for t, v in pts)
        s.append(f'<polyline points="{poly}" fill="none" stroke="{c}" stroke-width="2"/>')
        lx = 14 + 250 * i
        s.append(f'<rect x="{lx}" y="36" width="12" height="12" fill="{c}"/>'
                 f'<text x="{lx+17}" y="47" font-size="13">{html.escape(label)} (peak {max(v for _, v in pts):.0f})</text>')
    s.append("</g>")
    return "".join(s)


def to_png(svg_text, name, size):
    path = os.path.join(CHARTS, name + ".svg")
    with open(path, "w") as f:
        f.write(svg_text)
    subprocess.run(["qlmanage", "-t", "-s", str(size), "-o", CHARTS, path],
                   stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    png = path + ".png"
    if os.path.exists(png):
        os.replace(png, os.path.join(CHARTS, name + ".png"))
        return True
    return False


cons = read_csv("consumer_metrics.csv")
jvm = read_csv("consumer_jvm.csv")
db = read_csv("db_monitor.csv")
starts = [num(r, "epoch") for r in cons + jvm + db if num(r, "epoch") is not None]
t0 = min(starts) if starts else 0

panels = [
    ("DB write throughput", "rows/s", [("rows written/s", rate(cons, "dbRowsWritten", t0)),
                                         ("swipes consumed/s", rate(cons, "swipesProcessed", t0))]),
    ("Backlogs", "messages / rows", [("queue depth", series(cons, "totalQueueDepth", t0)),
                                      ("write-behind", series(cons, "dbPending", t0)),
                                      ("aggregator", series(cons, "aggregatorPending", t0))]),
    ("Ingest -> aggregate lag", "ms", [("avg lag", series(cons, "avgLagMs", t0)),
                                        ("max lag", series(cons, "maxLagMs", t0))]),
    ("Consumer JVM", "CPU % / RSS MB", [("CPU %", series(jvm, "cpu_pct", t0)),
                                         ("RSS MB", series(jvm, "rss_mb", t0))]),
    ("DB queries & inserts", "per second", [("QPS", series(db, "qps", t0)),
                                             ("inserts/s", series(db, "inserts_per_s", t0))]),
    ("DB connections & locks", "count / ms", [("connections", series(db, "conn_total", t0)),
                                               ("active", series(db, "conn_active", t0)),
                                               ("lock wait max ms", series(db, "lock_wait_max_ms", t0))]),
    ("DB buffer cache hit ratio", "%", [("hit %", series(db, "hit_ratio", t0))]),
    ("DB disk I/O & WAL", "per second", [("io writes/s", series(db, "io_writes_per_s", t0)),
                                          ("WAL writes/s", series(db, "wal_writes_per_s", t0))]),
]

W, H = 800, 360
head = '<svg xmlns="http://www.w3.org/2000/svg" font-family="Helvetica, Arial" '
for i, (title, unit, lines) in enumerate(panels):
    slug = "".join(c if c.isalnum() else "_" for c in title.lower()).strip("_")
    to_png(f'{head}width="{W}" height="{W}"><rect width="{W}" height="{W}" fill="white"/>'
           + panel(0, (W - H) // 2, W, H, title, unit, lines) + "</svg>", f"{i+1:02d}_{slug}", 1200)

# dashboard: 2 columns x 4 rows, square canvas so qlmanage does not pad it
cols, rows_n = 2, 4
D = cols * W   # 1600
ph = D // rows_n - 40
name = os.path.basename(OUT.rstrip("/"))
dash = [f'{head}width="{D}" height="{D}"><rect width="{D}" height="{D}" fill="#f3f4f6"/>',
        f'<text x="20" y="28" font-size="22" font-weight="bold">{html.escape(name)}</text>']
for i, (title, unit, lines) in enumerate(panels):
    x = (i % cols) * W + 10
    y = 40 + (i // cols) * (ph + 10)
    dash.append(panel(x, y, W - 20, ph, title, unit, lines))
dash.append("</svg>")
to_png("".join(dash), "dashboard", 2000)

# stress only: degradation curve, one point per load stage
stages = read_csv("stages.csv")
if stages:
    import re
    thr, p99, p50, dbr = [], [], [], []
    for i, st in enumerate(stages):
        try:
            ov = open(os.path.join(OUT, f"client_stage{st['stage']}_{st['threads']}t.log"), errors="replace").read().split("Overall", 1)[-1]
        except OSError:
            continue
        def g(p):
            m = re.search(p, ov)
            return float(m.group(1)) if m else None
        x = float(i)
        if g(r"Throughput:\s+([\d.]+)") is not None: thr.append((x, g(r"Throughput:\s+([\d.]+)")))
        if g(r"p99:\s+(\d+)") is not None: p99.append((x, g(r"p99:\s+(\d+)")))
        if g(r"Median:\s+(\d+)") is not None: p50.append((x, g(r"Median:\s+(\d+)")))
        a, b = float(st["start_epoch"]), float(st["end_epoch"])
        w = [(num(r, "epoch"), num(r, "dbRowsWritten")) for r in cons
             if num(r, "epoch") is not None and num(r, "dbRowsWritten") is not None and a <= num(r, "epoch") <= b]
        if len(w) > 1 and w[-1][0] > w[0][0]:
            dbr.append((x, (w[-1][1] - w[0][1]) / (w[-1][0] - w[0][0])))
    labels = [st["threads"] + " thr" for st in stages]

    def stage_panel(y, title, unit, lines):
        frag = panel(0, y, W, H, title, unit, lines)
        # replace the elapsed-time x labels with the stage thread counts
        frag = re.sub(r'<text x="[\d.]+" y="[\d.]+" font-size="13" text-anchor="middle" fill="#374151">[\d.]+s</text>', "", frag)
        frag = frag.replace("elapsed time", "load stage (client threads)")
        n = max(len(labels) - 1, 1)
        for i, lab in enumerate(labels):
            xx = 70 + (W - 86) * i / n
            frag = frag[:-4] + f'<text x="{xx}" y="{H - 20}" font-size="13" text-anchor="{'end' if i == len(labels) - 1 else ('start' if i == 0 else 'middle')}" fill="#374151">{html.escape(lab)}</text></g>'
        return frag

    two = (f'{head}width="{W}" height="{W}"><rect width="{W}" height="{W}" fill="white"/>'
           + stage_panel(20, "Degradation curve: throughput", "swipes/s, rows/s",
                         [("client swipes/s", thr), ("DB rows written/s", dbr)])
           + stage_panel(40 + H, "Degradation curve: POST latency", "ms",
                         [("p50", p50), ("p99", p99)])
           + "</svg>")
    to_png(two, "09_degradation_curve", 1200)

# summary.txt rendered as an image (for the report)
sp = os.path.join(OUT, "summary.txt")
if os.path.exists(sp):
    lines = open(sp, errors="replace").read().splitlines()
    for extra in ("db_monitor_console.txt",):
        p = os.path.join(OUT, extra)
        if os.path.exists(p):
            txt = open(p, errors="replace").read()
            if "DB monitor summary" in txt:
                lines += [""] + txt[txt.index("==== DB monitor summary"):].splitlines()
    lh = 22
    side = max(900, 40 + lh * len(lines), 12 * max((len(l) for l in lines), default=0))
    body = "".join(f'<text x="20" y="{40 + lh*i}" font-size="16" font-family="Menlo, monospace" '
                   f'xml:space="preserve">{html.escape(l)}</text>' for i, l in enumerate(lines))
    to_png(f'{head}width="{side}" height="{side}"><rect width="{side}" height="{side}" fill="white"/>'
           + body + "</svg>", "summary", 1600)

print("charts ->", CHARTS)
for f in sorted(os.listdir(CHARTS)):
    if f.endswith(".png"):
        print("  ", f)
