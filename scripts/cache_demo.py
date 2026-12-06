#!/usr/bin/env python3
"""Live demonstration of the shared SSSP cache (run against a server).

Start the service first, e.g.::

    docker compose up --build
    # or locally:
    pip install -r requirements-dev.txt
    uvicorn app.main:app --host 0.0.0.0 --port 8000

Then run::

    python3 scripts/cache_demo.py [BASE_URL]

The script walks the four required self-test scenarios and checks the
cache invariants live over HTTP:

1. orchestration / registration / revalidation share one cache
   (one Dijkstra for source A across all three);
2. an irrelevant batch re-price keeps the cached source result and the
   answer stays identical;
3. a new equal-cost diversion (distance unchanged, count changes) forces
   eviction + recomputation and the node segment is re-judged;
4. a batch containing an unknown link fails atomically (400, nothing
   applied) and later requests match the actual link costs.

It prints the cumulative ``cache_hits`` / ``compute_count`` counters from
``GET /topologies/{tid}/cache-stats`` after every step and exits non-zero
if any invariant check fails.
"""
from __future__ import annotations

import json
import sys
import urllib.error
import urllib.request

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://localhost:8000"

DEMO_EDGES = [
    {"source": "A", "target": "B", "cost": 1},
    {"source": "B", "target": "C", "cost": 1},
    {"source": "C", "target": "D", "cost": 1},
    {"source": "A", "target": "E", "cost": 2},
    {"source": "E", "target": "D", "cost": 2},
]
# B -> F -> D exists but F -> D starts at 5, so A->D is unique via B,C.
EXTENDED_EDGES = DEMO_EDGES + [
    {"source": "B", "target": "F", "cost": 1},
    {"source": "F", "target": "D", "cost": 5},
]
PATH = ["A", "B", "C", "D"]

failures: list[str] = []
checks = 0


def check(name: str, condition: bool, detail: str = "") -> None:
    global checks
    checks += 1
    mark = "PASS" if condition else "FAIL"
    print(f"  [{mark}] {name}" + (f" -- {detail}" if detail and not condition else ""))
    if not condition:
        failures.append(f"{name}: {detail}")


def call(method: str, path: str, body: dict | None = None):
    """Return (status_code, json_body)."""
    req = urllib.request.Request(
        BASE + path,
        method=method,
        data=json.dumps(body).encode() if body is not None else None,
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=15) as resp:
            return resp.status, json.loads(resp.read())
    except urllib.error.HTTPError as exc:
        return exc.code, json.loads(exc.read())


def show(title: str, payload: dict) -> None:
    print(f"\n=== {title} ===")
    print(json.dumps(payload, indent=2, ensure_ascii=False))


def stats(tid: str) -> dict:
    _, body = call("GET", f"/topologies/{tid}/cache-stats")
    return body


def line_stats(tid: str, label: str) -> dict:
    s = stats(tid)
    print(
        f"  stats[{label}] hits={s['cache_hits']} computes={s['compute_count']} "
        f"entries={s['entry_count']} cap={s['max_sources']} "
        f"cap_evict={s['capacity_evictions']} invalidated={s['invalidated_entries']} "
        f"sources={[e['source'] + ':' + e['direction'][:1] for e in s['entries']]}"
    )
    return s


def create(name: str, edges: list[dict], cap: int | None = None) -> str:
    body: dict = {"name": name, "edges": edges}
    if cap is not None:
        body["cache_max_sources"] = cap
    status, topo = call("POST", "/topologies", body)
    assert status == 201, (status, topo)
    print(f"created topology {topo['id']} ({name}, version {topo['version']})")
    return topo["id"]


def scenario_shared_cache() -> tuple[str, str, dict]:
    print("\n########## Scenario 1: shared cache across plan/register/revalidate ##########")
    tid = create("cache-shared", DEMO_EDGES, cap=8)
    line_stats(tid, "after create")

    _, planned = call("POST", f"/topologies/{tid}/plans",
                      {"path": PATH, "label_limit": 3})
    show("plan", {"label_count": planned["label_count"], "segments": planned["segments"]})
    check("initial plan is 1 node segment A->D",
          planned["label_count"] == 1 and planned["segments"][0]["target"] == "D")
    s = line_stats(tid, "after plan")
    check("exactly one real Dijkstra after first plan", s["compute_count"] == 1,
          f"compute_count={s['compute_count']}")
    check("DP probes reuse the in-call entry (hits>=2)", s["cache_hits"] >= 2,
          f"hits={s['cache_hits']}")

    _, reg = call("POST", f"/topologies/{tid}/registrations",
                  {"path": PATH, "label_limit": 3, "segments": planned["segments"]})
    rid = reg["id"]
    s = line_stats(tid, "after register")
    check("registration validation reuses A (no new Dijkstra)",
          s["compute_count"] == 1, f"compute_count={s['compute_count']}")

    _, rv = call("POST", f"/topologies/{tid}/registrations/{rid}/revalidate")
    check("revalidation valid before any price change", rv["status"] == "valid",
          rv.get("detail", ""))
    s = line_stats(tid, "after revalidate")
    check("revalidation reuses A (still one Dijkstra total)",
          s["compute_count"] == 1, f"compute_count={s['compute_count']}")
    return tid, rid, planned


def scenario_irrelevant(tid: str, rid: str, planned: dict) -> None:
    print("\n########## Scenario 2: irrelevant batch re-price keeps the entry ##########")
    before = stats(tid)
    status, upd = call("POST", f"/topologies/{tid}/cost-updates",
                       {"updates": [{"source": "E", "target": "D", "cost": 5}]})
    check("batch update accepted", status == 200 and upd["version"] == 2, str(upd))
    s = line_stats(tid, "after E->D 2->5")
    check("A entry retained (no invalidation)",
          s["invalidated_entries"] == 0 and s["entry_count"] == 1,
          f"invalidated={s['invalidated_entries']} entries={s['entry_count']}")
    check("compute counter unchanged by the update",
          s["compute_count"] == before["compute_count"])

    _, again = call("POST", f"/topologies/{tid}/plans",
                    {"path": PATH, "label_limit": 3})
    check("re-planned stack identical after irrelevant change",
          again["segments"] == planned["segments"], json.dumps(again["segments"]))
    s2 = line_stats(tid, "after re-plan")
    check("re-plan served from cache (no new Dijkstra)",
          s2["compute_count"] == s["compute_count"],
          f"computes {s['compute_count']} -> {s2['compute_count']}")
    check("hit counter grew on re-plan", s2["cache_hits"] > s["cache_hits"])

    _, rv = call("POST", f"/topologies/{tid}/registrations/{rid}/revalidate")
    check("registered stack still valid after irrelevant re-price",
          rv["status"] == "valid", rv.get("detail", ""))
    line_stats(tid, "after second revalidate")


def scenario_new_ecmp() -> None:
    print("\n########## Scenario 3: new equivalent diversion (distance unchanged) ##########")
    tid = create("cache-new-ecmp", EXTENDED_EDGES, cap=8)
    _, planned = call("POST", f"/topologies/{tid}/plans",
                      {"path": PATH, "label_limit": 3})
    check("before change: single node A->D",
          planned["label_count"] == 1 and planned["segments"][0]["hops"] == PATH,
          json.dumps(planned["segments"]))
    _, reg = call("POST", f"/topologies/{tid}/registrations",
                  {"path": PATH, "label_limit": 3, "segments": planned["segments"]})
    rid = reg["id"]
    comp_before = stats(tid)["compute_count"]

    status, upd = call("POST", f"/topologies/{tid}/cost-updates",
                       {"updates": [
                           {"source": "F", "target": "D", "cost": 1},  # ties B-C-D
                           {"source": "E", "target": "D", "cost": 4},  # irrelevant companion
                       ]})
    check("batch update accepted", status == 200, str(upd))
    s = line_stats(tid, "after F->D 5->1 (+E->D 2->4)")
    check("A entry evicted by the tying new cost",
          s["invalidated_entries"] >= 1 and
          ("forward", "A") not in {(e["direction"], e["source"]) for e in s["entries"]},
          json.dumps(s["entries"]))

    _, tight = call("POST", f"/topologies/{tid}/plans",
                     {"path": PATH, "label_limit": 1})
    check("limit=1 now infeasible with min 2 labels (ECMP)",
          (not tight["feasible"]) and tight["min_labels_required"] == 2,
          json.dumps(tight))

    _, replan = call("POST", f"/topologies/{tid}/plans",
                      {"path": PATH, "label_limit": 3})
    show("alternative plan under new ECMP", replan)
    check("re-plan needs 2 labels A->C + C->D",
          replan["feasible"] and replan["label_count"] == 2 and
          [seg["hops"] for seg in replan["segments"]] == [["A", "B", "C"], ["C", "D"]],
          json.dumps(replan["segments"]))

    _, rv = call("POST", f"/topologies/{tid}/registrations/{rid}/revalidate")
    show("revalidation with new diversion",
         {"status": rv["status"], "deviation": rv["deviation"],
          "alternative": rv["alternative"]["segments"] if rv.get("alternative") else None})
    dev = rv.get("deviation") or {}
    check("status at_risk", rv["status"] == "at_risk")
    check("earliest deviation at hop 1 (B) -> F",
          dev.get("hop_index") == 1 and dev.get("from_node") == "B" and
          dev.get("expected_next") == "C" and dev.get("alternative_next") == "F",
          json.dumps(dev))
    check("alternative stack has 2 labels",
          rv["alternative"]["label_count"] == 2)
    s = line_stats(tid, "after revalidation")
    check("cache actually recomputed after eviction",
          s["compute_count"] > comp_before,
          f"computes {comp_before} -> {s['compute_count']}")


def scenario_failed_batch(tid: str) -> None:
    print("\n########## Scenario 4: failed batch update is atomic ##########")
    _, planned = call("POST", f"/topologies/{tid}/plans",
                       {"path": PATH, "label_limit": 3})
    _, reg = call("POST", f"/topologies/{tid}/registrations",
                  {"path": PATH, "label_limit": 3, "segments": planned["segments"]})
    rid = reg["id"]
    s_before = line_stats(tid, "before failed batch")

    status, body = call("POST", f"/topologies/{tid}/cost-updates",
                        {"updates": [
                            {"source": "C", "target": "D", "cost": 99},  # valid
                            {"source": "X", "target": "Y", "cost": 1},     # unknown
                        ]})
    check("mixed batch rejected with 400", status == 400, f"status={status} body={body}")
    check("error mentions unknown link", "no link" in body.get("detail", ""), str(body))

    _, topo = call("GET", f"/topologies/{tid}")
    costs = {(e["source"], e["target"]): e["cost"] for e in topo["edges"]}
    check("version unchanged (still 2 from scenario 2 reprice)", topo["version"] == 2,
          f"version={topo['version']}")
    check("valid-looking first update was NOT applied (C->D still 1)",
          costs[("C", "D")] == 1, f"C->D={costs.get(('C','D'))}")

    s_after = stats(tid)
    check("cache counters unchanged by failed request",
          s_after["compute_count"] == s_before["compute_count"] and
          s_after["invalidated_entries"] == s_before["invalidated_entries"],
          f"before={s_before} after={s_after}")

    _, again = call("POST", f"/topologies/{tid}/plans",
                    {"path": PATH, "label_limit": 3})
    check("plan after error matches the live costs (A->D one label)",
          again["label_count"] == 1 and again["segments"] == planned["segments"],
          json.dumps(again["segments"]))
    _, rv = call("POST", f"/topologies/{tid}/registrations/{rid}/revalidate")
    check("revalidation after error still valid", rv["status"] == "valid",
          rv.get("detail", ""))
    line_stats(tid, "after recovery queries")


def main() -> int:
    print(f"Cache demonstration against {BASE}")
    status, health = call("GET", "/health")
    if status != 200:
        print(f"server not reachable at {BASE} (health status {status})")
        return 2
    print("health:", health)

    tid_shared, rid_shared, planned = scenario_shared_cache()
    scenario_irrelevant(tid_shared, rid_shared, planned)
    scenario_new_ecmp()
    scenario_failed_batch(tid_shared)

    status, overview = call("GET", "/cache-stats")
    print("\n=== Global cache overview (all topologies) ===")
    print(json.dumps(overview, indent=2, ensure_ascii=False))

    print(f"\n{checks} checks, {len(failures)} failure(s)")
    if failures:
        for f in failures:
            print("FAILED:", f)
        return 1
    print("ALL CACHE SCENARIO CHECKS PASSED")
    return 0


if __name__ == "__main__":
    sys.exit(main())
