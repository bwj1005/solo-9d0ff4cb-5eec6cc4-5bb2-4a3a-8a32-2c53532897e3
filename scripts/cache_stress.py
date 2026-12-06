#!/usr/bin/env python3
"""Interleaving stress for the shared cache against a running server.

Runs concurrent planners / revalidators while a writer thread alternates a
link price, then compares the final API plan against a fresh in-process
oracle built from the topology's actual edge costs (``app.sr.plan``).

Usage::

    python3 scripts/cache_stress.py [BASE_URL] [--threads N] [--rounds M]

The script uses ``httpx`` (see requirements-dev.txt) and imports the local
``app`` package purely as a correctness oracle; all traffic still goes over
HTTP to ``BASE_URL``.
"""
from __future__ import annotations

import json
import os
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor

import httpx

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

from app.sr import Graph, plan as oracle_plan  # noqa: E402

BASE = sys.argv[1] if len(sys.argv) > 1 and not sys.argv[1].startswith("--") else "http://localhost:8000"
THREADS = int(sys.argv[sys.argv.index("--threads") + 1]) if "--threads" in sys.argv else 8
ROUNDS = int(sys.argv[sys.argv.index("--rounds") + 1]) if "--rounds" in sys.argv else 25

EDGES = [
    {"source": "A", "target": "B", "cost": 1},
    {"source": "B", "target": "C", "cost": 1},
    {"source": "C", "target": "D", "cost": 1},
    {"source": "A", "target": "E", "cost": 2},
    {"source": "E", "target": "D", "cost": 2},
]
PATH = ["A", "B", "C", "D"]

errors: list[str] = []
lock = threading.Lock()


def record_error(msg: str) -> None:
    with lock:
        errors.append(msg)
    print("ERROR:", msg)


def main() -> int:
    started = time.time()
    with httpx.Client(base_url=BASE, timeout=20) as http:
        r = http.get("/health")
        r.raise_for_status()
        r = http.post("/topologies", json={"name": "cache-stress", "edges": EDGES})
        r.raise_for_status()
        tid = r.json()["id"]
        print(f"topology {tid} on {BASE}; threads={THREADS} rounds={ROUNDS}")

        planned = http.post(
            f"/topologies/{tid}/plans", json={"path": PATH, "label_limit": 3}
        ).json()
        reg = http.post(
            f"/topologies/{tid}/registrations",
            json={"path": PATH, "label_limit": 3, "segments": planned["segments"]},
        ).json()
        rid = reg["id"]

        stop = threading.Event()

        def reader(idx: int) -> None:
            client = httpx.Client(base_url=BASE, timeout=20)
            try:
                for i in range(ROUNDS):
                    resp = client.post(
                        f"/topologies/{tid}/plans",
                        json={"path": PATH, "label_limit": 3},
                    )
                    if resp.status_code != 200:
                        record_error(f"reader {idx} plan status {resp.status_code}: {resp.text}")
                        return
                    body = resp.json()
                    tiled = [n for seg in body["segments"] for n in seg["hops"][:-1]]
                    tiled.append(PATH[-1])
                    if tiled != PATH or not body["feasible"]:
                        record_error(f"reader {idx} bad plan at round {i}: {json.dumps(body)}")
                    if stop.is_set():
                        return
            finally:
                client.close()

        def revalidator(idx: int) -> None:
            client = httpx.Client(base_url=BASE, timeout=20)
            try:
                for i in range(max(1, ROUNDS // 2)):
                    resp = client.post(
                        f"/topologies/{tid}/registrations/{rid}/revalidate"
                    )
                    if resp.status_code != 200:
                        record_error(f"revalidator {idx} status {resp.status_code}: {resp.text}")
                        return
                    if resp.json()["status"] != "valid":
                        record_error(
                            f"revalidator {idx} unexpected status: {resp.text[:300]}"
                        )
            finally:
                client.close()

        def writer() -> None:
            client = httpx.Client(base_url=BASE, timeout=20)
            try:
                for i in range(ROUNDS * 2):
                    cost = 2 if i % 2 == 0 else 5
                    resp = client.post(
                        f"/topologies/{tid}/cost-updates",
                        json={"updates": [{"source": "E", "target": "D", "cost": cost}]},
                    )
                    if resp.status_code != 200:
                        record_error(f"writer status {resp.status_code}: {resp.text}")
                    time.sleep(0.002)  # widen the interleaving window
            finally:
                client.close()

        with ThreadPoolExecutor(max_workers=THREADS + 3) as pool:
            futures = [pool.submit(reader, i) for i in range(THREADS)]
            futures += [pool.submit(revalidator, i) for i in range(max(2, THREADS // 2))]
            wf = pool.submit(writer)
            for f in futures:
                f.result()
            wf.result()
        stop.set()

        edges = http.get(f"/topologies/{tid}").json()["edges"]
        costs = {(e["source"], e["target"]): e["cost"] for e in edges}
        print("final E->D cost:", costs[("E", "D")], "| version:",
              http.get(f"/topologies/{tid}").json()["version"])

        g = Graph()
        for e in edges:
            g.add_edge(e["source"], e["target"], e["cost"])
        expected = oracle_plan(g, PATH, 3)
        final = http.post(
            f"/topologies/{tid}/plans", json={"path": PATH, "label_limit": 3}
        ).json()
        ok = [s.to_dict() for s in expected.segments] == final["segments"]
        print("oracle matches final API plan:", ok)
        if not ok:
            record_error(
                f"oracle mismatch\nexpected={[s.to_dict() for s in expected.segments]}\n"
                f"api={final['segments']}"
            )

        stats = http.get(f"/topologies/{tid}/cache-stats").json()
        overview = http.get("/cache-stats").json()
        print("cache stats:", json.dumps(stats, indent=2))
        print("elapsed: %.2fs" % (time.time() - started))
        print("total overview:", json.dumps(overview, indent=2))

    if errors:
        print(f"\nSTRESS FAILED with {len(errors)} error(s)")
        return 1
    print("\nSTRESS PASSED: interleaved requests stayed consistent with live costs")
    return 0


if __name__ == "__main__":
    sys.exit(main())
