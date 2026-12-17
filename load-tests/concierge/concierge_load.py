#!/usr/bin/env python3
"""
Open-loop load driver for the SkiTrak concierge (Assignment 4, Part B).

Why a custom driver: POST /jobs answers 202 in a few milliseconds, so the HTTP
latency a normal load tool measures says nothing about the agent. What matters
is the time from submitting a job until it reaches SUCCEEDED or FAILED. This
driver submits jobs at a fixed arrival rate (open loop: a slow server does not
slow the arrivals down, the way real users would keep arriving), polls every
job to completion, and saves:

  jobs.csv            one row per request: kind, HTTP code, status, fallback,
                      fallbackReason, warnings, tokens, cost, and the server's
                      own created/started/finished timestamps
  series.json         the server's 1-second samples (queue depth, active
                      workers, breaker state, running totals) for this run
  metrics_final.json  GET /concierge/metrics at the end of the run
  summary.json        percentiles, rates and cost per 1K computed from jobs.csv

Only the Python 3 standard library is used.

The endpoint is never hardcoded: pass --base, or export CONCIERGE_BASE_URL once per terminal.
  local:  python3 concierge_load.py --base http://localhost:8080/concierge --label smoke --phases 0.5:20
  AWS:    export CONCIERGE_BASE_URL=http://<concierge-host>:8080/concierge
          python3 concierge_load.py --label healthy --skier-file skiers.csv --phases 0.5:60,1.0:60,2.0:60 --recap-ratio 0.1
"""
import argparse
import csv
import json
import os
import random
import sys
import threading
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor

# {resort} and {day} are filled in per skier (from --skier-file, or resort 3 / day 1 by default).
# The lift question stays on resort 3: the resort-info corpus describes lifts of resorts 1 and 3 only.
QUESTIONS = [
    # stats tool only
    "How did I do today?",
    # stats + leaderboard tool
    "What is my rank at resort {resort} on day {day}?",
    # stats + retrieval over the resort-info corpus
    "Which lift should I take next at resort 3?",
    # the assignment's example: stats + leaderboard + retrieval
    "How did I do today, and which lift should I hit next at resort {resort} to beat my friend on day {day}?",
]

TERMINAL = {"SUCCEEDED", "FAILED"}


def http_json(method, url, body=None, timeout=10.0):
    """Returns (status_code, parsed_json_or_None, elapsed_ms). Never raises."""
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, method=method,
                                 headers={"Content-Type": "application/json"})
    start = time.monotonic()
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read()
            code = resp.status
    except urllib.error.HTTPError as e:
        raw, code = e.read(), e.code
    except Exception:  # connection refused, timeout, reset ...
        return -1, None, (time.monotonic() - start) * 1000
    elapsed = (time.monotonic() - start) * 1000
    try:
        parsed = json.loads(raw) if raw else None
    except ValueError:
        parsed = None
    return code, parsed, elapsed


def parse_phases(text):
    """'0.5:60,1:60' -> [(0.5, 60.0), (1.0, 60.0)]  (jobs per second, seconds)."""
    phases = []
    for part in text.split(","):
        rate, seconds = part.split(":")
        phases.append((float(rate), float(seconds)))
    return phases


def percentile(sorted_values, p):
    """Nearest-rank percentile, the same rule ConciergeMetrics uses on the server."""
    if not sorted_values:
        return None
    rank = max(1, int(-(-p * len(sorted_values) // 100)))  # ceil(p/100 * n)
    return sorted_values[min(rank, len(sorted_values)) - 1]


def latency_stats(values):
    values = sorted(v for v in values if v is not None)
    if not values:
        return {"count": 0}
    return {
        "count": len(values),
        "mean": round(sum(values) / len(values), 1),
        "p50": percentile(values, 50),
        "p95": percentile(values, 95),
        "p99": percentile(values, 99),
        "max": values[-1],
    }


class Run:
    def __init__(self, args):
        self.args = args
        self.base = args.base.rstrip("/")
        self.rng = random.Random(args.seed)
        self.lock = threading.Lock()
        self.records = []          # every request, finished or not
        self.pending = {}          # jobId -> record still being polled
        self.submitting_done = threading.Event()

    # ---------------- submitting ----------------

    def new_request(self, seq, phase_index, rate):
        target = self.rng.choice(self.args.targets)
        skier = target["skierId"]
        if self.rng.random() < self.args.recap_ratio:
            kind, path = "recap", "/recaps"
            body = {"skierId": str(skier), "dayId": target["dayId"]}
        else:
            kind, path = "concierge", "/jobs"
            question = self.rng.choice(QUESTIONS).format(resort=target["resortId"], day=target["dayId"])
            body = {"skierId": str(skier), "question": question}
        return {"seq": seq, "kind": kind, "path": path, "body": body, "phase": phase_index,
                "phaseRate": rate, "skierId": skier}

    def submit(self, rec):
        rec["submitEpochMs"] = int(time.time() * 1000)
        rec["submitMono"] = time.monotonic()
        code, body, elapsed = http_json("POST", self.base + rec["path"], rec["body"])
        rec["httpCode"] = code
        rec["ackMs"] = round(elapsed, 1)
        if code == 202 and body and body.get("jobId"):
            rec["jobId"] = body["jobId"]
            rec["status"] = "PENDING"
            with self.lock:
                self.pending[rec["jobId"]] = rec
        else:
            # 503 = queue full (back-pressure), -1 = connection error
            rec["status"] = "REJECTED" if code == 503 else "SUBMIT_ERROR"
            rec["doneMono"] = time.monotonic()

    def submit_all(self, phases):
        senders = ThreadPoolExecutor(max_workers=64, thread_name_prefix="submit")
        seq = 0
        next_at = time.monotonic()
        for index, (rate, seconds) in enumerate(phases):
            phase_end = time.monotonic() + seconds
            print(f"  phase {index + 1}/{len(phases)}: {rate} req/s for {seconds:.0f} s", flush=True)
            while True:
                # Poisson arrivals: exponential gaps with mean 1/rate
                next_at += self.rng.expovariate(rate)
                if next_at >= phase_end:
                    next_at = phase_end
                    break
                delay = next_at - time.monotonic()
                if delay > 0:
                    time.sleep(delay)
                rec = self.new_request(seq, index + 1, rate)
                seq += 1
                with self.lock:
                    self.records.append(rec)
                senders.submit(self.submit, rec)
        senders.shutdown(wait=True)
        self.submitting_done.set()

    # ---------------- polling ----------------

    def poll_one(self, rec):
        prefix = "/recaps/" if rec["kind"] == "recap" else "/jobs/"
        code, job, _ = http_json("GET", self.base + prefix + rec["jobId"])
        if code != 200 or not job:
            return
        status = job.get("status")
        if status not in TERMINAL:
            return
        rec["doneMono"] = time.monotonic()
        rec["status"] = status
        rec["fallback"] = job.get("fallback")
        rec["fallbackReason"] = job.get("fallbackReason")
        rec["warnings"] = "|".join(job.get("warnings") or [])
        usage = job.get("usage") or {}
        rec["totalTokens"] = usage.get("totalTokens", 0)
        rec["costUsd"] = float(usage.get("estimatedCostUsd") or 0)
        rec["llmResponses"] = usage.get("responsesWithUsage", 0)
        rec["createdAtMs"] = job.get("createdAtMs")
        rec["startedAtMs"] = job.get("startedAtMs")
        rec["finishedAtMs"] = job.get("finishedAtMs")
        with self.lock:
            self.pending.pop(rec["jobId"], None)

    def poll_loop(self):
        pollers = ThreadPoolExecutor(max_workers=16, thread_name_prefix="poll")
        while True:
            with self.lock:
                batch = list(self.pending.values())
            now = time.monotonic()
            for rec in batch:
                if now - rec["submitMono"] > self.args.job_timeout:
                    rec["status"] = "CLIENT_TIMEOUT"
                    rec["doneMono"] = now
                    with self.lock:
                        self.pending.pop(rec["jobId"], None)
            with self.lock:
                batch = list(self.pending.values())
            list(pollers.map(self.poll_one, batch))
            if self.submitting_done.is_set() and not batch:
                break
            time.sleep(self.args.poll_interval)
        pollers.shutdown(wait=True)

    # ---------------- results ----------------

    def summarize(self, start_epoch_ms, end_epoch_ms):
        out = {"label": self.args.label, "phases": self.args.phases, "base": self.base,
               "skiers": self.args.targets,
               "startEpochMs": start_epoch_ms, "endEpochMs": end_epoch_ms,
               "mock": self.args.mock_note, "byKind": {}}
        for kind in ("concierge", "recap"):
            recs = [r for r in self.records if r["kind"] == kind]
            if not recs:
                continue
            done = [r for r in recs if r["status"] in TERMINAL]
            server_e2e = [r["finishedAtMs"] - r["createdAtMs"] for r in done
                          if r.get("finishedAtMs") and r.get("createdAtMs")]
            queue_wait = [r["startedAtMs"] - r["createdAtMs"] for r in done
                          if r.get("startedAtMs") and r.get("createdAtMs")]
            processing = [r["finishedAtMs"] - r["startedAtMs"] for r in done
                          if r.get("finishedAtMs") and r.get("startedAtMs")]
            client_e2e = [round((r["doneMono"] - r["submitMono"]) * 1000) for r in done]
            fallbacks = [r for r in done if r.get("fallback")]
            reasons = {}
            for r in fallbacks:
                key = r.get("fallbackReason") or "OTHER"
                reasons[key] = reasons.get(key, 0) + 1
            total_cost = sum(r.get("costUsd", 0) for r in done)
            n = len(recs)
            out["byKind"][kind] = {
                "requests": n,
                "accepted": sum(1 for r in recs if r.get("httpCode") == 202),
                "rejected503": sum(1 for r in recs if r["status"] == "REJECTED"),
                "submitErrors": sum(1 for r in recs if r["status"] == "SUBMIT_ERROR"),
                "clientTimeouts": sum(1 for r in recs if r["status"] == "CLIENT_TIMEOUT"),
                "succeeded": sum(1 for r in done if r["status"] == "SUCCEEDED"),
                "failed": sum(1 for r in done if r["status"] == "FAILED"),
                "fallback": len(fallbacks),
                "fallbackRate": round(len(fallbacks) / len(done), 4) if done else None,
                "fallbackByReason": reasons,
                "statsUnavailable": sum(1 for r in done if "STATS_UNAVAILABLE" in (r.get("warnings") or "")),
                "latencyMs": {
                    "endToEndServer": latency_stats(server_e2e),
                    "queueWait": latency_stats(queue_wait),
                    "processing": latency_stats(processing),
                    "endToEndClient": latency_stats(client_e2e),
                    "ack202": latency_stats([r["ackMs"] for r in recs if r.get("httpCode") == 202]),
                },
                "cost": {
                    "totalUsd": round(total_cost, 6),
                    "totalTokens": sum(r.get("totalTokens", 0) for r in done),
                    # every request counts, rejected and fallback ones included
                    "per1kRequestsUsd": round(total_cost / n * 1000, 4) if n else None,
                    "per1kLlmAnswersUsd": round(total_cost / (len(done) - len(fallbacks)) * 1000, 4)
                    if len(done) > len(fallbacks) else None,
                },
            }
        return out


def write_csv(path, records):
    fields = ["seq", "kind", "phase", "phaseRate", "skierId", "httpCode", "ackMs", "jobId", "status",
              "fallback", "fallbackReason", "warnings", "totalTokens", "llmResponses", "costUsd",
              "submitEpochMs", "createdAtMs", "startedAtMs", "finishedAtMs", "clientE2eMs", "question"]
    with open(path, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fields, extrasaction="ignore")
        writer.writeheader()
        for r in records:
            row = dict(r)
            if "doneMono" in r:
                row["clientE2eMs"] = round((r["doneMono"] - r["submitMono"]) * 1000)
            row["question"] = r["body"].get("question", "recap day %s" % r["body"].get("dayId"))
            writer.writerow(row)


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--base", default=os.environ.get("CONCIERGE_BASE_URL", "http://localhost:8080/concierge"),
                   help="concierge web app base URL; default $CONCIERGE_BASE_URL, else http://localhost:8080/concierge")
    p.add_argument("--label", required=True, help="run name, e.g. healthy, slow-model, rate-limited")
    p.add_argument("--phases", default="0.5:60,1.0:60,1.5:60",
                   help="comma list of rate:seconds (requests per second : phase length)")
    p.add_argument("--skier-file", default=None,
                   help="skiers.csv from make_test_data.py (skierId,resortId,dayId): real skiers with their resort/day")
    p.add_argument("--skiers", default="2,3,4,6,9,77",
                   help="skier IDs to pick from when no --skier-file is given (asked about resort 3, --recap-day)")
    p.add_argument("--recap-ratio", type=float, default=0.0,
                   help="fraction of requests sent to POST /recaps instead of /jobs")
    p.add_argument("--recap-day", type=int, default=1, help="day used with --skiers (no --skier-file)")
    p.add_argument("--poll-interval", type=float, default=0.25, help="seconds between polls")
    p.add_argument("--job-timeout", type=float, default=180, help="give up polling a job after this")
    p.add_argument("--seed", type=int, default=6650, help="same seed = same arrivals and questions")
    p.add_argument("--mock-note", default="", help="free text saved in summary.json, e.g. the mock settings")
    p.add_argument("--no-reset", action="store_true", help="do not POST /metrics/reset before the run")
    p.add_argument("--out", default=None, help="output folder (default results/<label>)")
    args = p.parse_args()
    if args.skier_file:
        with open(args.skier_file) as f:
            args.targets = [{"skierId": int(r["skierId"]), "resortId": int(r["resortId"]), "dayId": int(r["dayId"])}
                            for r in csv.DictReader(f)]
    else:
        args.targets = [{"skierId": int(x), "resortId": 3, "dayId": args.recap_day} for x in args.skiers.split(",")]
    if not args.targets:
        sys.exit("no skiers to test with")
    phases = parse_phases(args.phases)
    out_dir = args.out or os.path.join(os.path.dirname(os.path.abspath(__file__)), "results", args.label)
    os.makedirs(out_dir, exist_ok=True)

    run = Run(args)
    base = run.base
    code, _, _ = http_json("GET", base + "/metrics")
    if code != 200:
        sys.exit(f"GET {base}/metrics returned {code}. Is Tomcat running with the new concierge.war?")
    if not args.no_reset:
        http_json("POST", base + "/metrics/reset")
        time.sleep(1.2)  # let the sampler record one clean point after the reset

    total = sum(r * s for r, s in phases)
    print(f"[{args.label}] about {total:.0f} requests over {sum(s for _, s in phases):.0f} s -> {out_dir}")
    start_ms = int(time.time() * 1000)
    poller = threading.Thread(target=run.poll_loop, name="poll-loop")
    poller.start()
    run.submit_all(phases)
    print("  all submitted, waiting for the queue to drain ...", flush=True)
    poller.join()
    time.sleep(3)  # a few idle samples after the drain, so the graph shows the queue at 0
    end_ms = int(time.time() * 1000)

    _, series, _ = http_json("GET", base + "/metrics/series", timeout=30)
    series = [s for s in (series or []) if s.get("t", 0) >= start_ms - 2000]
    _, final, _ = http_json("GET", base + "/metrics", timeout=30)

    write_csv(os.path.join(out_dir, "jobs.csv"), run.records)
    with open(os.path.join(out_dir, "series.json"), "w") as f:
        json.dump(series, f)
    with open(os.path.join(out_dir, "metrics_final.json"), "w") as f:
        json.dump(final, f, indent=2)
    summary = run.summarize(start_ms, end_ms)
    with open(os.path.join(out_dir, "summary.json"), "w") as f:
        json.dump(summary, f, indent=2)

    for kind, s in summary["byKind"].items():
        lat = s["latencyMs"]["endToEndServer"]
        print(f"\n  {kind}: {s['requests']} requests, {s['succeeded']} succeeded, {s['failed']} failed, "
              f"{s['rejected503']} rejected (503), {s['clientTimeouts']} client timeouts")
        if lat.get("count"):
            print(f"    end-to-end ms  p50 {lat['p50']}  p95 {lat['p95']}  p99 {lat['p99']}  max {lat['max']}")
        print(f"    fallback {s['fallback']} ({s['fallbackRate']}) by reason {s['fallbackByReason']}")
        print(f"    cost ${s['cost']['totalUsd']}  = ${s['cost']['per1kRequestsUsd']} per 1K requests")
    if final:
        br = final.get("circuitBreakers", {}).get("llm", {})
        print(f"\n  LLM breaker: opened {br.get('timesOpened')} times, blocked {br.get('shortCircuited')} calls; "
              f"downstream 429s {final.get('downstream', {}).get('http429')}")
    print(f"\n  saved to {out_dir}")


if __name__ == "__main__":
    main()
