#!/usr/bin/env python3
"""
Resource-usage chart from monitoring/a2/system_metrics.sh CSVs (one per EC2 instance).

  python plot_system.py results/healthy/concierge.csv results/healthy/ingest-1.csv \
         --summary results/healthy/summary.json --out charts/07_resources_healthy.png

Each CSV has: time (unix s), cpu_pct, mem_used_mb, mem_total_mb, net_rx_kbps, net_tx_kbps.
--summary (optional) puts t=0 at the start of that load-test run and marks its end, so the
resource chart lines up with the latency and queue-depth charts of the same run.
The legend name is the CSV file name without .csv (e.g. concierge, ingest-1).
"""
import argparse
import csv
import json
import os

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402


def load(path):
    with open(path) as f:
        return [{k: float(v) for k, v in row.items()} for row in csv.DictReader(f)]


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("csvs", nargs="+")
    p.add_argument("--summary", help="summary.json of the run, to align t=0 with the run start")
    p.add_argument("--title", default="Resource usage during the run")
    p.add_argument("--out", default="07_resources.png")
    args = p.parse_args()

    start = end = None
    if args.summary:
        with open(args.summary) as f:
            s = json.load(f)
        start, end = s["startEpochMs"] / 1000, s["endEpochMs"] / 1000

    fig, (cpu_ax, mem_ax, net_ax) = plt.subplots(3, 1, figsize=(9, 8), sharex=True)
    for path in args.csvs:
        rows = load(path)
        if not rows:
            continue
        name = os.path.splitext(os.path.basename(path))[0]
        t0 = start if start is not None else rows[0]["time"]
        xs = [r["time"] - t0 for r in rows]
        cpu_ax.plot(xs, [r["cpu_pct"] for r in rows], label=name)
        mem_ax.plot(xs, [100 * r["mem_used_mb"] / r["mem_total_mb"] for r in rows], label=name)
        net_ax.plot(xs, [r["net_rx_kbps"] + r["net_tx_kbps"] for r in rows], label=name)
        cpu_ax.set_xlim(left=min(xs[0], 0))
    for ax, label in ((cpu_ax, "CPU busy %"), (mem_ax, "memory used %"), (net_ax, "network rx+tx KB/s")):
        ax.set_ylabel(label)
        ax.grid(alpha=0.3)
        if start is not None:
            ax.axvline(0, color="#999", ls="--", lw=1)
            ax.axvline(end - start, color="#999", ls="--", lw=1)
    cpu_ax.set_ylim(0, 100)
    mem_ax.set_ylim(0, 100)
    cpu_ax.legend(fontsize=8, loc="upper right")
    net_ax.set_xlabel("seconds since start of run" if start is not None else "seconds")
    fig.suptitle(args.title + ("  (dashed = run start / end)" if start is not None else ""))
    fig.tight_layout()
    os.makedirs(os.path.dirname(os.path.abspath(args.out)), exist_ok=True)
    fig.savefig(args.out, dpi=150)
    print("wrote", os.path.abspath(args.out))


if __name__ == "__main__":
    main()
