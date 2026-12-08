#!/usr/bin/env python3
"""
queue_monitor.py - poll the RabbitMQ management API during a load test.

Every --interval seconds (default 5) it reads the 10 resort queues
(resort.1 .. resort.10) and the dead-letter queue (skitrak.dlq), the names
declared in RabbitTopology.java, and appends one CSV row:

    total queue depth (ready + unacked over the resort queues),
    DLQ depth, publish / deliver / ack rates (msg/s, summed),
    number of consumers, and the depth of each resort queue.

Press Ctrl-C to stop. It then prints the peak and average queue depth and the
average producer (publish) and consumer (ack) rates for the report.

A failed poll (broker restarting during a failover test, network blip,
401, ...) is printed and counted, and polling continues.

Standard library only.

Example:
    python3 queue_monitor.py --host 54.1.2.3 --user admin --password secret \
        --out queue_4inst.csv
"""

import argparse
import contextlib
import io
import base64
import csv
import getpass
import json
import os
import sys
import time
import urllib.error
import urllib.parse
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

NUM_RESORTS = 10
RESORT_QUEUES = ["resort.%d" % i for i in range(1, NUM_RESORTS + 1)]
DLQ = "skitrak.dlq"

# A rate below this counts as "idle" when averaging only the active period.
ACTIVE_RATE = 1.0


def parse_args():
    p = argparse.ArgumentParser(description="Log RabbitMQ queue depth and rates to CSV.")
    p.add_argument("--host", required=True, help="broker host or IP (management UI host)")
    p.add_argument("--port", type=int, default=15672, help="management API port (default 15672)")
    p.add_argument("--user", default="admin", help="management user (default admin)")
    p.add_argument("--password", default=os.environ.get("RABBITMQ_PASS"),
                   help="password (default: $RABBITMQ_PASS, otherwise prompt)")
    p.add_argument("--vhost", default="/", help="virtual host (default /)")
    p.add_argument("--out", default=None,
                   help="CSV file name, e.g. queue_2inst.csv (saved in result-assignment2/); default queue_<timestamp>.csv")
    p.add_argument("--interval", type=float, default=5.0, help="seconds between polls (default 5)")
    p.add_argument("--timeout", type=float, default=4.0, help="HTTP timeout in seconds (default 4)")
    args = p.parse_args()
    if args.password is None:
        args.password = getpass.getpass("RabbitMQ password for %s: " % args.user)
    return args


def fetch_queues(args):
    """One request for all queues of the vhost; returns {name: queue-json}."""
    vhost = urllib.parse.quote(args.vhost, safe="")
    columns = "name,messages,messages_ready,messages_unacknowledged,consumers,message_stats"
    url = "http://%s:%d/api/queues/%s?columns=%s" % (args.host, args.port, vhost, columns)
    token = base64.b64encode(("%s:%s" % (args.user, args.password)).encode()).decode()
    req = urllib.request.Request(url, headers={"Authorization": "Basic " + token})
    with urllib.request.urlopen(req, timeout=args.timeout) as resp:
        return {q["name"]: q for q in json.load(resp)}


def rate(queue, key):
    """message_stats.<key>_details.rate, or 0 when the queue has no stats yet."""
    stats = queue.get("message_stats") or {}
    return float((stats.get(key + "_details") or {}).get("rate", 0.0))


def summarize(queues):
    resort = [queues[name] for name in RESORT_QUEUES if name in queues]
    missing = [name for name in RESORT_QUEUES if name not in queues]
    return {
        "total_depth": sum(q.get("messages", 0) for q in resort),
        "ready": sum(q.get("messages_ready", 0) for q in resort),
        "unacked": sum(q.get("messages_unacknowledged", 0) for q in resort),
        "dlq_depth": queues.get(DLQ, {}).get("messages", 0),
        "publish_rate": sum(rate(q, "publish") for q in resort),
        # deliver_get = deliveries to consumers (push + basic.get)
        "deliver_rate": sum(rate(q, "deliver_get") for q in resort),
        "ack_rate": sum(rate(q, "ack") for q in resort),
        "consumers": sum(q.get("consumers", 0) for q in resort),
        "per_queue": [queues.get(name, {}).get("messages", "") for name in RESORT_QUEUES],
        "missing": missing,
    }


def mean(values):
    return sum(values) / len(values) if values else 0.0


def print_summary(rows, failures, started, out):
    print()
    print("=" * 60)
    print("Queue monitor summary  (%s)" % out)
    print("-" * 60)
    print("Duration          : %.0f s, %d polls OK, %d failed"
          % (time.monotonic() - started, len(rows), failures))
    if not rows:
        print("No successful polls - nothing to summarize.")
        return
    # Queue depth = READY messages (the backlog). Unacked messages are already delivered to the
    # consumer (inside its prefetch window, up to 10 x PREFETCH_COUNT), so they are not backlog.
    depths = [r["ready"] for r in rows]
    active = [r for r in rows if r["publish_rate"] >= ACTIVE_RATE or r["ack_rate"] >= ACTIVE_RATE]
    print("Peak queue depth  : %d ready  (peak unacked/in-flight %d)"
          % (max(depths), max(r["unacked"] for r in rows)))
    print("Avg queue depth   : %.1f ready (all polls)" % mean(depths))
    print("Final DLQ depth   : %d (peak %d)"
          % (rows[-1]["dlq_depth"], max(r["dlq_depth"] for r in rows)))
    print("Avg publish rate  : %.1f msg/s (all polls)" % mean([r["publish_rate"] for r in rows]))
    print("Avg ack rate      : %.1f msg/s (all polls)" % mean([r["ack_rate"] for r in rows]))
    if active:
        print("While active (%d polls with a rate >= %.0f msg/s):" % (len(active), ACTIVE_RATE))
        print("  Avg queue depth : %.1f ready" % mean([r["ready"] for r in active]))
        print("  Avg producer    : %.1f msg/s (publish)" % mean([r["publish_rate"] for r in active]))
        print("  Avg consumer    : %.1f msg/s (ack)" % mean([r["ack_rate"] for r in active]))
        print("  Peak producer   : %.1f msg/s" % max(r["publish_rate"] for r in active))
        print("  Peak consumer   : %.1f msg/s" % max(r["ack_rate"] for r in active))
    print("Target: queue depth < 1000 -> %s"
          % ("MET" if max(depths) < 1000 else "NOT MET (peak %d)" % max(depths)))
    print("=" * 60)


def main():
    args = parse_args()
    header = ["timestamp", "elapsed_s", "total_depth", "ready", "unacked", "dlq_depth",
              "publish_rate", "deliver_rate", "ack_rate", "consumers"] + RESORT_QUEUES

    args.out = output_path(args.out, "queue")
    out_dir = os.path.dirname(os.path.abspath(args.out))
    os.makedirs(out_dir, exist_ok=True)
    rows, failures = [], 0
    started = time.monotonic()
    warned_missing = False

    print("Polling http://%s:%d every %.0fs -> %s  (Ctrl-C to stop)"
          % (args.host, args.port, args.interval, args.out))
    with open(args.out, "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(header)
        next_poll = time.monotonic()
        try:
            while True:
                now = datetime.now().isoformat(timespec="seconds")
                elapsed = time.monotonic() - started
                try:
                    s = summarize(fetch_queues(args))
                except (urllib.error.URLError, OSError, ValueError) as e:
                    # HTTPError (401/404/500) is a subclass of URLError.
                    failures += 1
                    print("%s  poll failed: %s" % (now, e), file=sys.stderr)
                else:
                    if s["missing"] and not warned_missing:
                        print("warning: queues not found: %s" % ", ".join(s["missing"]),
                              file=sys.stderr)
                        warned_missing = True
                    rows.append(s)
                    writer.writerow([now, "%.1f" % elapsed, s["total_depth"], s["ready"],
                                     s["unacked"], s["dlq_depth"], "%.1f" % s["publish_rate"],
                                     "%.1f" % s["deliver_rate"], "%.1f" % s["ack_rate"],
                                     s["consumers"]] + s["per_queue"])
                    f.flush()   # keep the CSV usable even if the Mac sleeps / is killed
                    print("%s  depth=%-7d dlq=%-5d pub=%8.1f/s deliver=%8.1f/s ack=%8.1f/s "
                          "consumers=%d" % (now, s["total_depth"], s["dlq_depth"],
                                            s["publish_rate"], s["deliver_rate"],
                                            s["ack_rate"], s["consumers"]))
                # fixed-rate schedule: a slow poll does not shift later ones
                # (if a poll took longer than the interval, skip ahead, no burst)
                next_poll = max(next_poll + args.interval, time.monotonic())
                time.sleep(max(0.0, next_poll - time.monotonic()))
        except KeyboardInterrupt:
            pass
    # print the summary AND save it next to the CSV for the report
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        print_summary(rows, failures, started, args.out)
    print(buf.getvalue(), end="")
    summary_path = os.path.splitext(args.out)[0] + "_summary.txt"
    with open(summary_path, "w") as sf:
        sf.write(buf.getvalue().lstrip("\n"))
    print("Saved %s and %s" % (args.out, summary_path))


if __name__ == "__main__":
    main()
