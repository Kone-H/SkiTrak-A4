#!/usr/bin/env python3
"""
consumer_monitor.py - poll the consumer's /metrics endpoint during a load test.

Every --interval seconds (default 2) it reads GET http://HOST:8081/metrics
(HealthServer.java) and appends one CSV row:

    swipesProcessed, processing rate, avgLagMs, maxLagMs, consumerThreads,
    totalQueueDepth, plus connected / deadLettered / duplicatesSkipped.

/metrics has no rate field, so the rate is computed here:
(swipesProcessed now - previous) / seconds between the two polls.

Lag: ConsumerMetrics reports avgLagMs / maxLagMs of the LAST CLOSED 10 s
window (ConsumerApp REPORT_INTERVAL_SECONDS). A 2 s poll therefore sees the
same window several times, and an idle window reports 0. For the summary
each distinct non-empty window is counted once, so idle time and repeated
reads do not distort the average.

Press Ctrl-C to stop. It then prints the average / peak processing rate and
the average / max lag, and checks the "consumer lag < 100 ms" target.

A failed poll (consumer restarting, broker failover, network blip) is
printed and counted, and polling continues.

Standard library only.

Example:
    python3 consumer_monitor.py --host 54.1.2.3 --out consumer_4inst.csv
"""

import argparse
import contextlib
import io
import csv
import json
import os
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime

# Outputs go to SkiTrak-System/result-assignment2/, wherever the script is run from.
RESULTS_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
                           "result-assignment2")


def output_path(out, prefix):
    """No --out: <prefix>_<timestamp>.csv; a bare file name also goes into RESULTS_DIR."""
    if not out:
        out = "%s_%s.csv" % (prefix, datetime.now().strftime("%Y%m%d-%H%M%S"))
    if not os.path.dirname(out):
        out = os.path.join(RESULTS_DIR, out)
    return out

LAG_TARGET_MS = 100


def parse_args():
    p = argparse.ArgumentParser(description="Log consumer /metrics to CSV.")
    p.add_argument("--host", required=True, help="consumer host or IP")
    p.add_argument("--port", type=int, default=8081, help="consumer HEALTH_PORT (default 8081)")
    p.add_argument("--out", default=None,
                   help="CSV file name, e.g. consumer_2inst.csv (saved in result-assignment2/); default consumer_<timestamp>.csv")
    p.add_argument("--interval", type=float, default=2.0, help="seconds between polls (default 2)")
    p.add_argument("--timeout", type=float, default=1.5, help="HTTP timeout in seconds (default 1.5)")
    return p.parse_args()


def fetch_metrics(url, timeout):
    with urllib.request.urlopen(url, timeout=timeout) as resp:
        return json.load(resp)


def mean(values):
    return sum(values) / len(values) if values else 0.0


def print_summary(rates, windows, failures, polls, processed, restarts, started, out):
    print()
    print("=" * 60)
    print("Consumer monitor summary  (%s)" % out)
    print("-" * 60)
    print("Duration          : %.0f s, %d polls OK, %d failed"
          % (time.monotonic() - started, polls, failures))
    if polls == 0:
        print("No successful polls - nothing to summarize.")
        return
    print("Swipes processed  : %d during monitoring%s"
          % (processed, " (%d consumer restart(s) seen)" % restarts if restarts else ""))
    if rates:
        active = [r for r in rates if r > 0]
        print("Avg rate          : %.1f swipes/s (all intervals)" % mean(rates))
        print("Avg rate (active) : %.1f swipes/s (%d intervals with rate > 0)"
              % (mean(active), len(active)))
        print("Peak rate         : %.1f swipes/s" % max(rates))
    if windows:
        avg_lag = mean([w[0] for w in windows])
        max_lag = max(w[1] for w in windows)
        print("Avg lag           : %.1f ms (mean of %d non-empty 10 s windows)"
              % (avg_lag, len(windows)))
        print("Max lag           : %d ms" % max_lag)
        print("Target: avg lag < %d ms -> %s"
              % (LAG_TARGET_MS, "MET" if avg_lag < LAG_TARGET_MS else "NOT MET"))
        over = sum(1 for w in windows if w[0] >= LAG_TARGET_MS)
        if over:
            print("        %d of %d windows had avg lag >= %d ms"
                  % (over, len(windows), LAG_TARGET_MS))
    else:
        print("Lag               : no non-empty lag window seen")
    print("=" * 60)


def main():
    args = parse_args()
    url = "http://%s:%d/metrics" % (args.host, args.port)
    header = ["timestamp", "elapsed_s", "connected", "swipes_processed", "rate_per_s",
              "avg_lag_ms", "max_lag_ms", "consumer_threads", "total_queue_depth",
              "dead_lettered", "duplicates_skipped"]

    args.out = output_path(args.out, "consumer")
    out_dir = os.path.dirname(os.path.abspath(args.out))
    os.makedirs(out_dir, exist_ok=True)
    started = time.monotonic()
    rates, windows = [], []          # windows: (avgLagMs, maxLagMs) per distinct lag window
    failures = polls = 0
    processed = restarts = 0
    prev_count = prev_time = None
    prev_window = None

    print("Polling %s every %.0fs -> %s  (Ctrl-C to stop)" % (url, args.interval, args.out))
    with open(args.out, "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(header)
        next_poll = time.monotonic()
        try:
            while True:
                now = datetime.now().isoformat(timespec="seconds")
                t = time.monotonic()
                try:
                    m = fetch_metrics(url, args.timeout)
                    count = int(m.get("swipesProcessed", 0))
                    avg_lag = float(m.get("avgLagMs", 0))
                    max_lag = int(m.get("maxLagMs", 0))
                except (urllib.error.URLError, OSError, ValueError, TypeError) as e:
                    failures += 1
                    print("%s  poll failed: %s" % (now, e), file=sys.stderr)
                else:
                    polls += 1
                    rate = ""
                    if prev_count is not None and count >= prev_count:
                        # also correct across failed polls: delta / real elapsed time
                        rate = (count - prev_count) / (t - prev_time)
                        rates.append(rate)
                        processed += count - prev_count
                    elif prev_count is not None:
                        # counter went down: the consumer process restarted
                        print("%s  swipesProcessed dropped %d -> %d (consumer restarted)"
                              % (now, prev_count, count), file=sys.stderr)
                        processed += count
                        restarts += 1
                    prev_count, prev_time = count, t

                    # count each non-empty 10 s lag window once
                    window = (avg_lag, max_lag)
                    if window != prev_window and (avg_lag != 0 or max_lag != 0):
                        windows.append(window)
                    prev_window = window

                    writer.writerow([now, "%.1f" % (t - started), m.get("connected"), count,
                                     "" if rate == "" else "%.1f" % rate,
                                     avg_lag, max_lag, m.get("consumerThreads"),
                                     m.get("totalQueueDepth"), m.get("deadLettered"),
                                     m.get("duplicatesSkipped")])
                    f.flush()
                    print("%s  processed=%-9d rate=%8s/s lag avg=%7.1fms max=%5dms "
                          "threads=%s depth=%s"
                          % (now, count, "-" if rate == "" else "%.1f" % rate, avg_lag,
                             max_lag, m.get("consumerThreads"), m.get("totalQueueDepth")))
                next_poll = max(next_poll + args.interval, time.monotonic())
                time.sleep(max(0.0, next_poll - time.monotonic()))
        except KeyboardInterrupt:
            pass
    # print the summary AND save it next to the CSV for the report
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        print_summary(rates, windows, failures, polls, processed, restarts, started, args.out)
    print(buf.getvalue(), end="")
    summary_path = os.path.splitext(args.out)[0] + "_summary.txt"
    with open(summary_path, "w") as sf:
        sf.write(buf.getvalue().lstrip("\n"))
    print("Saved %s and %s" % (args.out, summary_path))


if __name__ == "__main__":
    main()
