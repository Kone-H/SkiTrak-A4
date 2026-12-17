#!/usr/bin/env python3
"""
Charts and a comparison table for concierge load-test runs (Assignment 4, Part B).

Give it the result folders written by concierge_load.py, healthy run first:
  python plot_results.py results/healthy results/slow-model results/rate-limited --out charts

Writes into --out:
  01_latency_percentiles.png  p50/p95/p99 end-to-end latency per run (before/after degradation)
  02_queue_depth.png          queue depth and active workers over time, breaker OPEN shaded
  03_latency_over_time.png    every job's end-to-end latency against its submit time
  04_outcomes.png             LLM answers vs fallbacks (by reason) vs 503 rejections
  05_cost_per_1k.png          cost per 1,000 requests and per 1,000 LLM answers
  06_throughput.png           jobs finished per second over time
  comparison.md               the numbers behind the charts, ready to paste into the report

Needs matplotlib (pip install matplotlib).
"""
import argparse
import csv
import json
import os

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

COLORS = ["#2a6fdb", "#e8833a", "#c23b6b", "#3aa76d", "#7a5cc2"]
REASON_COLORS = {"LLM_ANSWER": "#3aa76d", "LLM_CIRCUIT_OPEN": "#c23b6b", "LLM_TIMEOUT": "#e8833a",
                 "LLM_HTTP_ERROR": "#7a5cc2", "OTHER": "#999999", "FAILED": "#333333", "REJECTED_503": "#bbbbbb"}


def load_run(folder):
    with open(os.path.join(folder, "summary.json")) as f:
        summary = json.load(f)
    with open(os.path.join(folder, "series.json")) as f:
        series = json.load(f)
    with open(os.path.join(folder, "jobs.csv")) as f:
        jobs = list(csv.DictReader(f))
    return {"name": summary["label"], "summary": summary, "series": series, "jobs": jobs}


def num(value):
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def concierge(run):
    return run["summary"]["byKind"].get("concierge", {})


def plot_percentiles(runs, out):
    fig, ax = plt.subplots(figsize=(8, 4.5))
    labels = ["p50", "p95", "p99"]
    width = 0.8 / len(runs)
    for i, run in enumerate(runs):
        lat = concierge(run).get("latencyMs", {}).get("endToEndServer", {})
        values = [(lat.get(k) or 0) / 1000 for k in labels]
        xs = [x + i * width for x in range(len(labels))]
        bars = ax.bar(xs, values, width, label=run["name"], color=COLORS[i % len(COLORS)])
        ax.bar_label(bars, fmt="%.1f s", fontsize=8, padding=2)
    ax.set_xticks([x + width * (len(runs) - 1) / 2 for x in range(len(labels))])
    ax.set_xticklabels(labels)
    ax.set_ylabel("end-to-end latency (s)\nsubmit -> SUCCEEDED/FAILED")
    ax.set_title("Concierge end-to-end latency percentiles")
    ax.legend()
    ax.grid(axis="y", alpha=0.3)
    fig.tight_layout()
    fig.savefig(os.path.join(out, "01_latency_percentiles.png"), dpi=150)
    plt.close(fig)


def shade_open(ax, xs, states):
    """Shades the time ranges where the LLM breaker was OPEN or HALF_OPEN."""
    start = None
    for x, state in zip(xs, states):
        if state in ("OPEN", "HALF_OPEN") and start is None:
            start = x
        elif state not in ("OPEN", "HALF_OPEN") and start is not None:
            ax.axvspan(start, x, color="#c23b6b", alpha=0.15, lw=0)
            start = None
    if start is not None and xs:
        ax.axvspan(start, xs[-1], color="#c23b6b", alpha=0.15, lw=0)


def plot_queue_depth(runs, out):
    fig, axes = plt.subplots(len(runs), 1, figsize=(9, 2.6 * len(runs)), sharex=True, squeeze=False)
    capacity = None
    for i, run in enumerate(runs):
        ax = axes[i][0]
        series = run["series"]
        if not series:
            ax.set_title(run["name"] + " (no samples)")
            continue
        t0 = run["summary"]["startEpochMs"]
        xs = [(s["t"] - t0) / 1000 for s in series]
        shade_open(ax, xs, [s.get("llmBreaker") for s in series])
        ax.plot(xs, [s["queueDepth"] for s in series], color=COLORS[i % len(COLORS)], label="queue depth")
        ax.plot(xs, [s["activeWorkers"] for s in series], color="#555555", lw=1, ls="--", label="active workers")
        if any(s.get("recapQueueDepth") for s in series):
            ax.plot(xs, [s.get("recapQueueDepth", 0) for s in series], color="#3aa76d", lw=1,
                    label="recap queue depth")
        capacity = capacity or concierge(run).get("queueCapacity")
        ax.set_ylabel("jobs")
        ax.set_title(f"{run['name']}  (shaded = LLM circuit breaker open)", fontsize=10)
        ax.grid(alpha=0.3)
        ax.legend(loc="upper left", fontsize=8)
    axes[-1][0].set_xlabel("seconds since start of run")
    fig.suptitle("Concierge queue depth over time (queue capacity 100)")
    fig.tight_layout()
    fig.savefig(os.path.join(out, "02_queue_depth.png"), dpi=150)
    plt.close(fig)


def plot_latency_over_time(runs, out):
    fig, axes = plt.subplots(len(runs), 1, figsize=(9, 2.6 * len(runs)), sharex=True, squeeze=False)
    for i, run in enumerate(runs):
        ax = axes[i][0]
        t0 = run["summary"]["startEpochMs"]
        ok_x, ok_y, fb_x, fb_y = [], [], [], []
        for job in run["jobs"]:
            if job["kind"] != "concierge":
                continue
            created, finished = num(job.get("createdAtMs")), num(job.get("finishedAtMs"))
            if created is None or finished is None:
                continue
            x, y = (created - t0) / 1000, (finished - created) / 1000
            if job.get("fallback") == "True":
                fb_x.append(x)
                fb_y.append(y)
            else:
                ok_x.append(x)
                ok_y.append(y)
        ax.scatter(ok_x, ok_y, s=8, color="#3aa76d", label="LLM answer")
        ax.scatter(fb_x, fb_y, s=8, color="#c23b6b", label="fallback")
        ax.set_ylabel("latency (s)")
        ax.set_title(run["name"], fontsize=10)
        ax.grid(alpha=0.3)
        ax.legend(loc="upper left", fontsize=8)
    axes[-1][0].set_xlabel("submit time (seconds since start of run)")
    fig.suptitle("End-to-end latency of every concierge job")
    fig.tight_layout()
    fig.savefig(os.path.join(out, "03_latency_over_time.png"), dpi=150)
    plt.close(fig)


def outcome_counts(run):
    s = concierge(run)
    reasons = s.get("fallbackByReason", {})
    counts = {"LLM_ANSWER": s.get("succeeded", 0) - s.get("fallback", 0)}
    for key in ("LLM_CIRCUIT_OPEN", "LLM_TIMEOUT", "LLM_HTTP_ERROR", "OTHER"):
        counts[key] = reasons.get(key, 0)
    counts["FAILED"] = s.get("failed", 0)
    counts["REJECTED_503"] = s.get("rejected503", 0)
    return counts


def plot_outcomes(runs, out):
    fig, ax = plt.subplots(figsize=(8, 4.5))
    names = [r["name"] for r in runs]
    bottoms = [0] * len(runs)
    for key, color in REASON_COLORS.items():
        values = [outcome_counts(r)[key] for r in runs]
        if not any(values):
            continue
        ax.bar(names, values, bottom=bottoms, color=color, label=key)
        bottoms = [b + v for b, v in zip(bottoms, values)]
    ax.set_ylabel("concierge requests")
    ax.set_title("Request outcomes: LLM answer, fallback by reason, or rejected")
    ax.legend(fontsize=8, loc="upper left", bbox_to_anchor=(1, 1))
    ax.grid(axis="y", alpha=0.3)
    fig.tight_layout()
    fig.savefig(os.path.join(out, "04_outcomes.png"), dpi=150)
    plt.close(fig)


def plot_cost(runs, out):
    fig, ax = plt.subplots(figsize=(8, 4.5))
    names = [r["name"] for r in runs]
    per_req = [concierge(r).get("cost", {}).get("per1kRequestsUsd") or 0 for r in runs]
    per_ans = [concierge(r).get("cost", {}).get("per1kLlmAnswersUsd") or 0 for r in runs]
    xs = range(len(runs))
    b1 = ax.bar([x - 0.2 for x in xs], per_req, 0.4, label="per 1K requests (all)", color="#2a6fdb")
    b2 = ax.bar([x + 0.2 for x in xs], per_ans, 0.4, label="per 1K LLM answers", color="#e8833a")
    ax.bar_label(b1, fmt="$%.2f", fontsize=8)
    ax.bar_label(b2, fmt="$%.2f", fontsize=8)
    ax.set_xticks(list(xs))
    ax.set_xticklabels(names)
    ax.set_ylabel("USD (Mock LLM token pricing)")
    ax.set_title("Concierge cost per 1,000 requests")
    ax.legend()
    ax.grid(axis="y", alpha=0.3)
    fig.tight_layout()
    fig.savefig(os.path.join(out, "05_cost_per_1k.png"), dpi=150)
    plt.close(fig)


def plot_throughput(runs, out):
    fig, ax = plt.subplots(figsize=(9, 4))
    for i, run in enumerate(runs):
        series = run["series"]
        if len(series) < 2:
            continue
        t0 = run["summary"]["startEpochMs"]
        xs, ys = [], []
        for prev, cur in zip(series, series[1:]):
            dt = (cur["t"] - prev["t"]) / 1000
            if dt > 0:
                xs.append((cur["t"] - t0) / 1000)
                ys.append((cur["finished"] - prev["finished"]) / dt)
        # 5-second moving average so the line is readable
        smooth = [sum(ys[max(0, k - 4):k + 1]) / len(ys[max(0, k - 4):k + 1]) for k in range(len(ys))]
        ax.plot(xs, smooth, color=COLORS[i % len(COLORS)], label=run["name"])
    ax.set_xlabel("seconds since start of run")
    ax.set_ylabel("jobs finished / s (5 s avg)")
    ax.set_title("Concierge throughput")
    ax.grid(alpha=0.3)
    ax.legend()
    fig.tight_layout()
    fig.savefig(os.path.join(out, "06_throughput.png"), dpi=150)
    plt.close(fig)


def max_queue(run):
    return max((s["queueDepth"] for s in run["series"]), default=0)


def write_table(runs, out):
    def cell(value, scale=1, fmt="{:.2f}"):
        return "-" if value is None else fmt.format(value / scale)

    rows = [
        ("Requests", lambda s, r: str(s.get("requests"))),
        ("Succeeded / failed / rejected 503", lambda s, r: f"{s.get('succeeded')} / {s.get('failed')} / "
                                                            f"{s.get('rejected503')}"),
        ("p50 end-to-end (s)", lambda s, r: cell(s["latencyMs"]["endToEndServer"].get("p50"), 1000)),
        ("p95 end-to-end (s)", lambda s, r: cell(s["latencyMs"]["endToEndServer"].get("p95"), 1000)),
        ("p99 end-to-end (s)", lambda s, r: cell(s["latencyMs"]["endToEndServer"].get("p99"), 1000)),
        ("max end-to-end (s)", lambda s, r: cell(s["latencyMs"]["endToEndServer"].get("max"), 1000)),
        ("p50 / p99 queue wait (s)", lambda s, r: cell(s["latencyMs"]["queueWait"].get("p50"), 1000) + " / "
                                                   + cell(s["latencyMs"]["queueWait"].get("p99"), 1000)),
        ("p50 / p99 processing (s)", lambda s, r: cell(s["latencyMs"]["processing"].get("p50"), 1000) + " / "
                                                   + cell(s["latencyMs"]["processing"].get("p99"), 1000)),
        ("p99 POST /jobs ack (ms)", lambda s, r: cell(s["latencyMs"]["ack202"].get("p99"), 1, "{:.0f}")),
        ("Max queue depth", lambda s, r: str(max_queue(r))),
        ("Fallback rate", lambda s, r: cell(s.get("fallbackRate"), 0.01, "{:.1f}%")),
        ("Fallback by reason", lambda s, r: ", ".join(f"{k} {v}" for k, v in s.get("fallbackByReason", {}).items())
         or "none"),
        ("LLM breaker opened / calls blocked", lambda s, r: breaker_text(r)),
        ("Cost per 1K requests (USD)", lambda s, r: cell(s["cost"].get("per1kRequestsUsd"), 1, "${:.2f}")),
        ("Cost per 1K LLM answers (USD)", lambda s, r: cell(s["cost"].get("per1kLlmAnswersUsd"), 1, "${:.2f}")),
    ]
    lines = ["| Metric | " + " | ".join(r["name"] for r in runs) + " |",
             "|---|" + "---|" * len(runs)]
    for title, fn in rows:
        lines.append(f"| {title} | " + " | ".join(fn(concierge(r), r) for r in runs) + " |")
    text = "## Concierge load test comparison\n\n" + "\n".join(lines) + "\n"
    recaps = [r for r in runs if "recap" in r["summary"]["byKind"]]
    if recaps:
        text += "\n## Daily recap requests in the same runs\n\n| Run | Requests | p50 / p99 (s) | Cost per 1K |\n|---|---|---|---|\n"
        for r in recaps:
            s = r["summary"]["byKind"]["recap"]
            lat = s["latencyMs"]["endToEndServer"]
            text += (f"| {r['name']} | {s['requests']} | {cell(lat.get('p50'), 1000)} / {cell(lat.get('p99'), 1000)}"
                     f" | {cell(s['cost'].get('per1kRequestsUsd'), 1, '${:.2f}')} |\n")
    with open(os.path.join(out, "comparison.md"), "w") as f:
        f.write(text)
    print(text)


def breaker_text(run):
    path = os.path.join(run["folder"], "metrics_final.json")
    try:
        with open(path) as f:
            llm = json.load(f)["circuitBreakers"]["llm"]
        return f"{llm['timesOpened']} / {llm['shortCircuited']}"
    except (OSError, KeyError, TypeError, ValueError):
        return "-"


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("folders", nargs="+", help="result folders from concierge_load.py, healthy first")
    p.add_argument("--out", default="charts")
    args = p.parse_args()
    os.makedirs(args.out, exist_ok=True)
    runs = []
    for folder in args.folders:
        run = load_run(folder)
        run["folder"] = folder
        runs.append(run)
    plot_percentiles(runs, args.out)
    plot_queue_depth(runs, args.out)
    plot_latency_over_time(runs, args.out)
    plot_outcomes(runs, args.out)
    plot_cost(runs, args.out)
    plot_throughput(runs, args.out)
    write_table(runs, args.out)
    print(f"charts written to {os.path.abspath(args.out)}")


if __name__ == "__main__":
    main()
