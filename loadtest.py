"""Load test for evaluation (handbook section 10 / tests T7, T8). Needs: pip install httpx

Sends a fixed number of continue requests with a fixed number of concurrent users and
reports measured throughput, latency percentiles, error rate and where the time went.
Every run is appended to results.csv so runs with different replica counts can be compared.

    python loadtest.py --url http://localhost:8000 --requests 30 --users 10 --stories 10 --label "1 replica"

--stories N spreads requests over N stories (1 = everyone edits the same story, which
measures conflict/retry cost; N = users means mostly independent stories).

Stage breakdown (from the timestamps the system records for every request):
    queue_wait  = picked_up - enqueued        (request waiting in JetStream for an orchestrator)
    writers     = proposals_done - picked_up  (plot/character/dialogue agents, incl. task queueing)
    continuity  = continuity_done - proposals_done
    commit      = committed - continuity_done (version-checked database transaction)
Timestamps come from different processes; on a cluster, clock skew between nodes adds small errors.
"""
import argparse
import asyncio
import csv
import os
import statistics
import time
from datetime import datetime

import httpx


def pct(values, p):
    """p-th percentile (nearest-rank) of a list of numbers."""
    if not values:
        return float("nan")
    s = sorted(values)
    k = max(0, min(len(s) - 1, round(p / 100 * len(s) + 0.5) - 1))
    return s[k]


async def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--url", default="http://localhost:8000")
    ap.add_argument("--requests", type=int, default=30, help="total continue requests")
    ap.add_argument("--users", type=int, default=10, help="concurrent users")
    ap.add_argument("--stories", type=int, default=10, help="number of stories to spread requests over")
    ap.add_argument("--label", default="", help="free text saved with the result, e.g. '3 replicas'")
    ap.add_argument("--fake-delay", default="", help="FAKE_DELAY the servers run with (recorded only)")
    ap.add_argument("--csv", default="results.csv")
    a = ap.parse_args()

    async with httpx.AsyncClient(base_url=a.url, timeout=300) as c:
        sids = [(await c.post("/stories", json={"title": f"load {i}", "opening": "A storm hit the harbour."})).json()["id"]
                for i in range(a.stories)]
        queue = asyncio.Queue()
        for i in range(a.requests):
            queue.put_nowait(i)
        results = []

        async def user(u):
            while True:
                try:
                    i = queue.get_nowait()
                except asyncio.QueueEmpty:
                    return
                start = time.time()
                try:
                    r = await c.post(f"/stories/{sids[i % a.stories]}/continue",
                                     json={"prompt": f"idea {i}", "user": f"user{u}"})
                    body = r.json()
                    ok = r.status_code == 200
                except Exception as e:
                    ok, body = False, {"error": str(e)}
                results.append({"ok": ok, "latency": time.time() - start, "body": body})

        t0 = time.time()
        await asyncio.gather(*(user(u) for u in range(a.users)))
        window = time.time() - t0

    good = [r for r in results if r["ok"]]
    lat = [r["latency"] for r in good]
    stages = {"queue_wait": ("enqueued", "picked_up"), "writers": ("picked_up", "proposals_done"),
              "continuity": ("proposals_done", "continuity_done"), "commit": ("continuity_done", "committed")}
    stage_med = {}
    for name, (s, e) in stages.items():
        vals = [r["body"]["timings"][e] - r["body"]["timings"][s] for r in good
                if r["body"].get("timings", {}).get(s) and r["body"]["timings"].get(e)]
        stage_med[name] = statistics.median(vals) if vals else float("nan")
    retries = sum(max(0, r["body"].get("attempts", 1) - 1) for r in good)
    agents_used = sorted({v for r in good for v in r["body"].get("agents", {}).values() if v})

    row = {
        "time": datetime.now().isoformat(timespec="seconds"), "label": a.label,
        "requests": a.requests, "users": a.users, "stories": a.stories,
        "fake_delay": a.fake_delay,
        "completed": len(good), "failed": len(results) - len(good),
        "window_s": round(window, 2),
        "throughput_req_s": round(len(good) / window, 3),
        "turns_per_min": round(60 * len(good) / window, 1),
        "error_rate_pct": round(100 * (len(results) - len(good)) / len(results), 1),
        "p50_s": round(pct(lat, 50), 3), "p95_s": round(pct(lat, 95), 3), "max_s": round(max(lat, default=0), 3),
        **{f"median_{k}_s": round(v, 3) for k, v in stage_med.items()},
        "conflict_retries": retries, "distinct_agent_replicas": len(agents_used),
    }

    print(f"\n=== {a.label or 'run'}: {a.requests} requests, {a.users} users, {a.stories} stories ===")
    for k, v in row.items():
        print(f"{k:>24}: {v}")
    print(f"{'agent replicas seen':>24}: {', '.join(agents_used)}")
    errors = {r['body'].get('error') or r['body'].get('detail') for r in results if not r["ok"]}
    if errors:
        print(f"{'errors':>24}: {errors}")

    new_file = not os.path.exists(a.csv)
    with open(a.csv, "a", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(row))
        if new_file:
            w.writeheader()
        w.writerow(row)
    print(f"\nappended to {a.csv}")


asyncio.run(main())
