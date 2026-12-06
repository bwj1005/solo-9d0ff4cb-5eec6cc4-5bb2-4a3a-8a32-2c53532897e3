"""Tests for the shared per-topology SSSP cache.

Covers the requirements of the cache task:

* orchestration / registration validation / revalidation (incl. the
  alternative stack) share one cache per topology;
* configurable retained-source capacity (per topology field + env default)
  with LRU eviction;
* the batch re-pricing reuse predicate (old price AND new price candidates
  strictly above the cached distance to the edge end);
* a new equivalent shortest path with unchanged distance forces
  recomputation and re-judgement of node segments;
* a failed batch update is atomic and later requests match live costs;
* update/query interleaving stays consistent.
"""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor

import pytest
from fastapi.testclient import TestClient

from app.main import app, store
from app.sr import Graph, plan
from app.spcache import SPSourceCache

DEMO_EDGES = [
    {"source": "A", "target": "B", "cost": 1},
    {"source": "B", "target": "C", "cost": 1},
    {"source": "C", "target": "D", "cost": 1},
    {"source": "A", "target": "E", "cost": 2},
    {"source": "E", "target": "D", "cost": 2},
]
# Adds B -> F -> D; F -> D starts expensive (5) so A->D has a unique SP.
EXTENDED_EDGES = DEMO_EDGES + [
    {"source": "B", "target": "F", "cost": 1},
    {"source": "F", "target": "D", "cost": 5},
]
PATH = ["A", "B", "C", "D"]


def make_graph(edges) -> Graph:
    g = Graph()
    for e in edges:
        g.add_edge(e["source"], e["target"], e["cost"])
    return g


@pytest.fixture()
def client():
    store.reset()
    return TestClient(app)


def create_topology(client, edges=DEMO_EDGES, **extra):
    body = {"name": "cache-test", "edges": edges}
    body.update(extra)
    resp = client.post("/topologies", json=body)
    assert resp.status_code == 201, resp.text
    return resp.json()


def cache_stats(client, tid):
    resp = client.get(f"/topologies/{tid}/cache-stats")
    assert resp.status_code == 200, resp.text
    return resp.json()


def plan_path(client, tid, limit=3, path=PATH):
    resp = client.post(
        f"/topologies/{tid}/plans", json={"path": path, "label_limit": limit}
    )
    assert resp.status_code == 200, resp.text
    return resp.json()


def register_stack(client, tid, plan_body, limit=3, path=PATH):
    resp = client.post(
        f"/topologies/{tid}/registrations",
        json={
            "path": path,
            "label_limit": limit,
            "segments": plan_body["segments"],
        },
    )
    assert resp.status_code == 201, resp.text
    return resp.json()


def update_costs(client, tid, updates):
    return client.post(
        f"/topologies/{tid}/cost-updates", json={"updates": updates}
    )


def cost_map(client, tid) -> dict[tuple[str, str], int]:
    body = client.get(f"/topologies/{tid}").json()
    return {(e["source"], e["target"]): e["cost"] for e in body["edges"]}


# ---------------------------------------------------------------------------
# Cache unit behaviour
# ---------------------------------------------------------------------------
class TestSPCacheUnit:
    def test_forward_hits_and_computes_are_counted(self):
        g = make_graph(DEMO_EDGES)
        cache = SPSourceCache(max_sources=4)
        d1, c1 = cache.forward(g, "A")
        assert cache.compute_count == 1
        assert cache.cache_hits == 0
        d2, c2 = cache.forward(g, "A")
        assert d2 == d1 and c2 == c1
        assert cache.compute_count == 1
        assert cache.cache_hits == 1

        rd = cache.reverse(g, "D")
        assert rd["A"] == 3 and rd["E"] == 2
        assert cache.compute_count == 2
        cache.reverse(g, "D")
        assert cache.compute_count == 2
        assert cache.cache_hits == 2

    def test_lru_cap_evicts_oldest_source(self):
        g = make_graph(
            [
                {"source": "A", "target": "B", "cost": 1},
                {"source": "B", "target": "C", "cost": 1},
                {"source": "C", "target": "D", "cost": 1},
            ]
        )
        cache = SPSourceCache(max_sources=2)
        cache.forward(g, "A")
        cache.forward(g, "B")
        cache.forward(g, "C")  # evicts A
        stats = cache.stats()
        assert stats["entry_count"] == 2
        assert stats["capacity_evictions"] == 1
        keys = {(e["direction"], e["source"]) for e in stats["entries"]}
        assert keys == {("forward", "B"), ("forward", "C")}

    def test_irrelevant_batch_keeps_forward_entry(self):
        g = make_graph(DEMO_EDGES)
        cache = SPSourceCache()
        cached_dist, cached_count = cache.forward(g, "A")
        # E -> D is not on an A shortest path (A-E-D = 4 vs A-B-C-D = 3);
        # raising it 2 -> 5 keeps both candidate checks strict.
        g.set_cost("E", "D", 5)
        cache.note_price_batch([("E", "D", 2, 5)])
        assert cache.stats()["entry_count"] == 1
        assert cache.invalidated_entries == 0
        # The cached result must equal a live recomputation.
        d, count = cache.forward(g, "A")  # hit
        live_d, live_c = g.shortest_paths_from("A")
        assert d == live_d and count == live_c
        assert cached_dist == d

    def test_old_tight_edge_evicts_entry(self):
        g = make_graph(DEMO_EDGES)
        cache = SPSourceCache()
        cache.forward(g, "A")
        # C -> D is on the unique A->D shortest path: old candidate is equal.
        g.set_cost("C", "D", 3)
        cache.note_price_batch([("C", "D", 1, 3)])
        assert cache.stats()["entry_count"] == 0
        assert cache.invalidated_entries == 1

    def test_new_equal_shortest_path_evicts_despite_unchanged_distance(self):
        g = make_graph(EXTENDED_EDGES)  # F -> D = 5
        cache = SPSourceCache()
        cache.forward(g, "A")
        assert g.shortest_paths_from("A")[0]["D"] == 3
        # Lower F -> D to 1: A-B-F-D now also costs 3 (new ECMP),
        # distance to D stays 3 but the new-cost candidate ties.
        g.set_cost("F", "D", 1)
        cache.note_price_batch([("F", "D", 5, 1)])
        assert cache.stats()["entry_count"] == 0
        dist, count = cache.forward(g, "A")  # recompute
        assert dist["D"] == 3          # distance unchanged ...
        assert count["D"] == 2         # ... but a new equivalent SP appeared

    def test_reverse_entry_uses_symmetric_predicate(self):
        g = make_graph(DEMO_EDGES)
        cache = SPSourceCache()
        cache.reverse(g, "D")  # distances to D
        # C -> D is tight for the reverse Dijkstra as well -> evict.
        cache.note_price_batch([("C", "D", 1, 3)])
        assert cache.stats()["entry_count"] == 0

        cache2 = SPSourceCache()
        cache2.reverse(g, "D")
        # Re-pricing A -> E 2 -> 3 is irrelevant to distances-to-D labels.
        cache2.note_price_batch([("A", "E", 2, 3)])
        assert cache2.stats()["entry_count"] == 1


# ---------------------------------------------------------------------------
# API: shared cache + stats
# ---------------------------------------------------------------------------
class TestCacheStatsAPI:
    def test_stats_endpoint_reports_config_and_empty_counters(self, client):
        topo = create_topology(client, cache_max_sources=4)
        tid = topo["id"]
        assert topo["cache_max_sources"] == 4
        stats = cache_stats(client, tid)
        assert stats["topology_id"] == tid
        assert stats["max_sources"] == 4
        assert stats["entry_count"] == 0
        assert stats["cache_hits"] == 0
        assert stats["compute_count"] == 0
        assert stats["entries"] == []
        # Alias path works too.
        assert client.get(f"/topologies/{tid}/cache").status_code == 200

    def test_plan_register_revalidate_share_one_cache(self, client):
        tid = create_topology(client)["id"]
        planned = plan_path(client, tid)
        # The demo plan probes source A at k=1 (miss -> one Dijkstra),
        # k=2 and k=3 (both intra-plan hits).
        stats = cache_stats(client, tid)
        assert stats["compute_count"] == 1
        assert stats["cache_hits"] == 2
        assert ("forward", "A") in {(e["direction"], e["source"]) for e in stats["entries"]}

        reg = register_stack(client, tid, planned)
        stats = cache_stats(client, tid)
        assert stats["compute_count"] == 1  # registration reused A ...
        assert stats["cache_hits"] == 3     # ... one more lookup hit

        rv = client.post(
            f"/topologies/{tid}/registrations/{reg['id']}/revalidate"
        )
        assert rv.status_code == 200, rv.text
        assert rv.json()["status"] == "valid"
        stats = cache_stats(client, tid)
        # Revalidation's uniqueness check reuses the same A result: across
        # plan + register + revalidate there is still exactly ONE Dijkstra.
        assert stats["compute_count"] == 1
        assert stats["cache_hits"] == 4

    def test_global_overview_aggregates_topologies(self, client):
        t1 = create_topology(client, name="t1")["id"]
        t2 = create_topology(client, name="t2", edges=DEMO_EDGES[:3])["id"]
        plan_path(client, t1)
        plan_path(client, t2, path=["A", "B", "C"])
        overview = client.get("/cache-stats").json()
        assert {t["topology_id"] for t in overview["topologies"]} == {t1, t2}
        assert overview["total_compute_count"] >= 2
        assert overview["total_cache_hits"] >= 0
        per = {t["topology_id"]: t for t in overview["topologies"]}
        assert per[t1]["compute_count"] >= 1
        assert per[t2]["compute_count"] >= 1

    def test_env_default_cap_and_per_topology_override(self, client, monkeypatch):
        monkeypatch.setenv("SR_SP_CACHE_MAX_SOURCES", "2")
        tid_env = create_topology(client)["id"]
        assert cache_stats(client, tid_env)["max_sources"] == 2

        tid_explicit = create_topology(client, cache_max_sources=7)["id"]
        assert cache_stats(client, tid_explicit)["max_sources"] == 7

    def test_invalid_cache_cap_rejected(self, client):
        resp = client.post(
            "/topologies", json={"name": "bad-cap", "edges": DEMO_EDGES,
                                 "cache_max_sources": 0}
        )
        assert resp.status_code == 422


# ---------------------------------------------------------------------------
# Required self-test scenarios
# ---------------------------------------------------------------------------
class TestRequiredScenarios:
    def test_irrelevant_reprice_reuses_cache_and_matches_live(self, client):
        tid = create_topology(client)["id"]
        planned = plan_path(client, tid)
        reg = register_stack(client, tid, planned)

        before = cache_stats(client, tid)
        assert before["compute_count"] == 1

        # Irrelevant batch: E -> D 2 -> 5 (detour gets even worse).
        resp = update_costs(client, tid, [{"source": "E", "target": "D", "cost": 5}])
        assert resp.status_code == 200, resp.text
        assert resp.json()["version"] == 2

        after_update = cache_stats(client, tid)
        assert after_update["invalidated_entries"] == 0
        assert { (e["direction"], e["source"]) for e in after_update["entries"] } == {
            ("forward", "A")
        }
        computes_after_update = after_update["compute_count"]
        hits_after_update = after_update["cache_hits"]

        # Re-planning: the cached A result is reused; answer unchanged.
        # One plan probes A three times (k=1,2,3) -> three cache hits.
        again = plan_path(client, tid)
        assert again["segments"] == planned["segments"]
        assert again["label_count"] == planned["label_count"]
        stats = cache_stats(client, tid)
        assert stats["compute_count"] == computes_after_update
        assert stats["cache_hits"] == hits_after_update + 3

        # Revalidation of the registered stack stays valid via the cache.
        hits_before_rv = stats["cache_hits"]
        rv = client.post(
            f"/topologies/{tid}/registrations/{reg['id']}/revalidate"
        ).json()
        assert rv["status"] == "valid"
        assert rv["deviation"] is None
        stats = cache_stats(client, tid)
        assert stats["compute_count"] == computes_after_update
        assert stats["cache_hits"] == hits_before_rv + 1

        # Oracle: a fresh graph built from the API's actual edge costs.
        edges = [
            {"source": s, "target": t, "cost": c}
            for (s, t), c in cost_map(client, tid).items()
        ]
        oracle = plan(make_graph(edges), PATH, 3)
        assert oracle.feasible
        assert [s.to_dict() for s in oracle.segments] == again["segments"]

    def test_new_equivalent_diversion_forces_recompute_and_rejudgement(self, client):
        tid = create_topology(client, edges=EXTENDED_EDGES)["id"]
        planned = plan_path(client, tid, limit=3)
        assert planned["label_count"] == 1
        assert planned["segments"][0]["target"] == "D"
        reg = register_stack(client, tid, planned, limit=3)

        comp_before = cache_stats(client, tid)["compute_count"]

        # One relevant edge creates a new equal-cost route via F (distance
        # A->D stays 3); the companion E->D change is irrelevant to A.
        resp = update_costs(
            client, tid,
            [
                {"source": "F", "target": "D", "cost": 1},
                {"source": "E", "target": "D", "cost": 4},
            ],
        )
        assert resp.status_code == 200, resp.text
        stats = cache_stats(client, tid)
        assert stats["invalidated_entries"] >= 1
        assert ("forward", "A") not in {
            (e["direction"], e["source"]) for e in stats["entries"]
        }

        # With ECMP at D the one-label node segment is impossible at limit 1;
        # minimum labels rise to 2 even though the shortest distance is unchanged.
        tight = plan_path(client, tid, limit=1)
        assert not tight["feasible"]
        assert tight["min_labels_required"] == 2

        # At limit 3 the planner emits A->C + C->D (2 labels).
        replan = plan_path(client, tid, limit=3)
        assert replan["feasible"]
        assert replan["label_count"] == 2
        assert replan["segments"] == [
            {"type": "node", "source": "A", "target": "C", "hops": ["A", "B", "C"]},
            {"type": "node", "source": "C", "target": "D", "hops": ["C", "D"]},
        ]

        # Revalidation pinpoints the new diversion at hop 1 (B -> F).
        rv = client.post(
            f"/topologies/{tid}/registrations/{reg['id']}/revalidate"
        )
        assert rv.status_code == 200, rv.text
        body = rv.json()
        assert body["status"] == "at_risk"
        dev = body["deviation"]
        assert dev["hop_index"] == 1
        assert dev["from_node"] == "B"
        assert dev["expected_next"] == "C"
        assert dev["alternative_next"] == "F"
        assert body["alternative"]["label_count"] == 2
        assert [s["target"] for s in body["alternative"]["segments"]] == ["C", "D"]

        # Recomputation actually happened after the eviction.
        final_stats = cache_stats(client, tid)
        assert final_stats["compute_count"] > comp_before

        # Oracle agreement with live costs.
        edges = [
            {"source": s, "target": t, "cost": c}
            for (s, t), c in cost_map(client, tid).items()
        ]
        oracle = plan(make_graph(edges), PATH, 3)
        assert [s.to_dict() for s in oracle.segments] == replan["segments"]

    def test_failed_batch_update_is_atomic_and_queries_stay_consistent(self, client):
        tid = create_topology(client)["id"]
        planned = plan_path(client, tid)
        reg = register_stack(client, tid, planned)
        comp_before = cache_stats(client, tid)["compute_count"]

        # Batch: a valid re-price first, then an unknown link -> whole batch 400.
        resp = update_costs(
            client, tid,
            [
                {"source": "C", "target": "D", "cost": 99},
                {"source": "X", "target": "Y", "cost": 1},
            ],
        )
        assert resp.status_code == 400
        assert "no link" in resp.json()["detail"]

        # Nothing was applied: version stays 1 and C->D is still 1.
        topo = client.get(f"/topologies/{tid}").json()
        assert topo["version"] == 1
        assert cost_map(client, tid)[("C", "D")] == 1

        # Cache was not invalidated and still serves the original A result.
        stats = cache_stats(client, tid)
        assert stats["compute_count"] == comp_before
        assert stats["invalidated_entries"] == 0
        assert ("forward", "A") in {
            (e["direction"], e["source"]) for e in stats["entries"]
        }

        # Subsequent planning / revalidation match live (unchanged) costs.
        again = plan_path(client, tid)
        assert again["segments"] == planned["segments"]
        rv = client.post(
            f"/topologies/{tid}/registrations/{reg['id']}/revalidate"
        ).json()
        assert rv["status"] == "valid"

        # A later successful batch still works and bumps the version.
        ok = update_costs(client, tid, [{"source": "C", "target": "D", "cost": 3}])
        assert ok.status_code == 200
        assert ok.json()["version"] == 2
        rv2 = client.post(
            f"/topologies/{tid}/registrations/{reg['id']}/revalidate"
        ).json()
        assert rv2["status"] == "at_risk"
        assert rv2["deviation"]["alternative_next"] == "E"

    def test_interleaved_updates_and_queries_remain_consistent(self, client):
        tid = create_topology(client)["id"]
        planned = plan_path(client, tid)
        reg = register_stack(client, tid, planned)

        def reader(_idx: int) -> bool:
            # Each thread owns its TestClient; the Store/cache are global and
            # the per-topology lock serialises graph+cache critical sections.
            c = TestClient(app)
            for _ in range(12):
                r = c.post(
                    f"/topologies/{tid}/plans",
                    json={"path": PATH, "label_limit": 3},
                )
                assert r.status_code == 200, r.text
                body = r.json()
                assert body["feasible"] is True
                # Every emitted stack must tile the specified path exactly.
                tiled = [n for seg in body["segments"] for n in seg["hops"][:-1]]
                tiled.append(PATH[-1])
                assert tiled == PATH
                assert body["label_count"] <= 3
            return True

        def revalidator(_idx: int) -> bool:
            c = TestClient(app)
            for _ in range(8):
                r = c.post(
                    f"/topologies/{tid}/registrations/{reg['id']}/revalidate"
                )
                assert r.status_code == 200, r.text
                # E->D toggles never creates ECMP on A-B-C-D, so the
                # registered A->D node segment stays valid throughout.
                assert r.json()["status"] == "valid"
            return True

        def writer() -> bool:
            c = TestClient(app)
            for i in range(24):
                cost = 2 if i % 2 == 0 else 5
                r = c.post(
                    f"/topologies/{tid}/cost-updates",
                    json={"updates": [{"source": "E", "target": "D", "cost": cost}]},
                )
                assert r.status_code == 200, r.text
            return True

        with ThreadPoolExecutor(max_workers=10) as pool:
            futures = [pool.submit(reader, i) for i in range(6)]
            futures += [pool.submit(revalidator, i) for i in range(2)]
            futures.append(pool.submit(writer))
            for fut in futures:
                assert fut.result() is True

        # Final writer state: 24 updates, last index 23 -> cost 5.
        assert cost_map(client, tid)[("E", "D")] == 5
        edges = [
            {"source": s, "target": t, "cost": c}
            for (s, t), c in cost_map(client, tid).items()
        ]
        oracle = plan(make_graph(edges), PATH, 3)
        final = plan_path(client, tid)
        assert [s.to_dict() for s in oracle.segments] == final["segments"]
        assert final["label_count"] == 1

        # Counters are monotonic and the cache is still coherent.
        stats = cache_stats(client, tid)
        assert stats["compute_count"] >= 1
        assert stats["cache_hits"] > 0
