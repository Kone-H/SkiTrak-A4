#!/usr/bin/env python3
"""
Builds the Part B test data from skiers that really exist in the database. READ-ONLY:
it only sends GET /skiers/{id}/stats to server-v3 and writes two local files.

  python3 make_test_data.py --stats-base http://<alb-dns>/ski-servlet --skiers 2,3,4,6,9,77 --day 1

Writes, next to this script:
  skiers.csv                      skierId,resortId,dayId,runs,vertical,favoriteLift
                                  (the resort where the skier did the most runs that day)
                                  -> python3 concierge_load.py --skier-file skiers.csv ...
  jmeter/concierge_questions.csv  skierId|question rows for JMeter, 4 questions per skier

Skiers with no rides on --day (HTTP 404, or no entry for that day) are left out and reported.
"""
import argparse
import csv
import json
import os
import sys
import urllib.error
import urllib.request

# {resort} and {day} come from skiers.csv. The lift question stays on resort 3 on purpose:
# the resort-info corpus describes lifts of resorts 1 and 3 only (see resort-info.json).
QUESTION_TEMPLATES = [
    "How did I do today?",
    "What is my rank at resort {resort} on day {day}?",
    "Which lift should I take next at resort 3?",
    "How did I do today, and which lift should I hit next at resort {resort} to beat my friend on day {day}?",
]


def get_stats(base, skier):
    url = f"{base.rstrip('/')}/skiers/{skier}/stats"
    try:
        with urllib.request.urlopen(url, timeout=10) as resp:
            return resp.status, json.loads(resp.read())
    except urllib.error.HTTPError as e:
        return e.code, None
    except Exception as e:  # connection refused, timeout ...
        return f"error: {e}", None


def main():
    here = os.path.dirname(os.path.abspath(__file__))
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--stats-base", default=os.environ.get("SKITRAK_STATS_BASE"),
                   help="server-v3 base URL, e.g. http://<alb-dns>/ski-servlet (or $SKITRAK_STATS_BASE)")
    p.add_argument("--skiers", default="2,3,4,6,9,77")
    p.add_argument("--day", type=int, default=1)
    p.add_argument("--out", default=os.path.join(here, "skiers.csv"))
    p.add_argument("--jmeter-out", default=os.path.join(here, "jmeter", "concierge_questions.csv"))
    args = p.parse_args()
    if not args.stats_base:
        sys.exit("give --stats-base http://<host>/ski-servlet")

    rows, skipped = [], []
    print(f"{'skier':>6} {'HTTP':>5}  day-{args.day} resorts (runs)")
    for skier in [int(s) for s in args.skiers.split(",")]:
        code, stats = get_stats(args.stats_base, skier)
        days = [d for d in (stats or {}).get("perResortDay", []) if d.get("dayID") == args.day]
        summary = ", ".join(f"resort {d['resortID']} ({d['runs']})" for d in days) or "-"
        print(f"{skier:>6} {str(code):>5}  {summary}")
        if not days:
            skipped.append(skier)
            continue
        best = max(days, key=lambda d: (d["runs"], d["vertical"]))
        rows.append({"skierId": skier, "resortId": best["resortID"], "dayId": args.day, "runs": best["runs"],
                     "vertical": best["vertical"], "favoriteLift": best.get("favoriteLift")})

    if not rows:
        sys.exit("no skier has rides on that day - nothing written")
    with open(args.out, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)
    os.makedirs(os.path.dirname(args.jmeter_out), exist_ok=True)
    with open(args.jmeter_out, "w") as f:
        f.write("skierId|question\n")
        # interleave skiers so consecutive JMeter iterations ask different skiers
        for template in QUESTION_TEMPLATES:
            for r in rows:
                f.write(f"{r['skierId']}|{template.format(resort=r['resortId'], day=r['dayId'])}\n")
    print(f"\nwrote {args.out} ({len(rows)} skiers) and {args.jmeter_out} ({len(rows) * len(QUESTION_TEMPLATES)} questions)")
    if skipped:
        print(f"left out (no day-{args.day} rides): {', '.join(map(str, skipped))}")


if __name__ == "__main__":
    main()
