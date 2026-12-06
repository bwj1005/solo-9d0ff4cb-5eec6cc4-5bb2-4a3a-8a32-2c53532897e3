"""In-memory storage for topologies and their registered segment stacks.

This is an offline planning tool, so state lives in process memory.  The
original registration is never mutated: re-pricing creates a new topology
version and revalidation only appends audit history entries.

Each topology record additionally owns:

- ``lock``: an ``RLock`` serialising graph mutation together with all
  shortest-path computations and cache maintenance for that topology
  (FastAPI runs sync endpoints in a thread pool);
- ``sp_cache``: the shared :class:`~app.spcache.SPSourceCache` used by
  planning, registration validation and revalidation (including the
  alternative stack).
"""
from __future__ import annotations

import threading
import uuid
from datetime import datetime, timezone
from typing import Optional

from .spcache import SPSourceCache, configured_max_sources
from .sr import Graph, GraphError, Segment


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _new_id() -> str:
    return uuid.uuid4().hex[:12]


class Store:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._topologies: dict[str, dict] = {}

    def reset(self) -> None:
        with self._lock:
            self._topologies.clear()

    # -- topologies -----------------------------------------------------
    def create_topology(
        self, name: str, graph: Graph, cache_max_sources: Optional[int] = None
    ) -> dict:
        cache_cap = (
            cache_max_sources
            if cache_max_sources is not None
            else configured_max_sources()
        )
        with self._lock:
            rec = {
                "id": _new_id(),
                "name": name,
                "graph": graph,
                "version": 1,
                "created_at": _now(),
                "registrations": {},
                "lock": threading.RLock(),
                "sp_cache": SPSourceCache(cache_cap),
            }
            self._topologies[rec["id"]] = rec
            return rec

    def get_topology(self, topology_id: str) -> Optional[dict]:
        return self._topologies.get(topology_id)

    def list_topologies(self) -> list[dict]:
        with self._lock:
            return list(self._topologies.values())

    def apply_cost_updates(
        self, topo: dict, updates: list[tuple[str, str, int]]
    ) -> int:
        """Apply a batch of new link costs; bumps the topology version.

        The batch is validated in full *before* any link is mutated, so a
        bad update (unknown link, non-positive cost) leaves the topology
        and its cache exactly as they were.  After a successful commit the
        shared SSSP cache is validated with the spec's reuse predicate:
        source results that cannot be proven still-valid are evicted.

        The per-topology lock makes the whole
        validate -> apply -> invalidate -> version-bump sequence atomic
        relative to planning / validation / revalidation requests.
        """
        lock: threading.RLock = topo["lock"]
        with lock:
            graph: Graph = topo["graph"]

            # Phase 1: validate every update and coalesce duplicates by link.
            old_costs: dict[tuple[str, str], int] = {}
            final_costs: dict[tuple[str, str], int] = {}
            for source, target, cost in updates:
                Graph._check_cost(cost)
                if not graph.has_edge(source, target):
                    raise GraphError(
                        f"no link {source!r} -> {target!r} in topology"
                    )
                key = (source, target)
                if key not in old_costs:
                    old_costs[key] = graph.edge_cost(source, target)
                final_costs[key] = cost

            # Phase 2: commit all costs (validation above guarantees success).
            changes: list[tuple[str, str, int, int]] = []
            for (source, target), new_cost in final_costs.items():
                graph.set_cost(source, target, new_cost)
                changes.append(
                    (source, target, old_costs[(source, target)], new_cost)
                )

            # Phase 3: keep cache entries that the reuse predicate proves
            # still valid; evict everything else so later requests recompute
            # from the actual link costs.
            topo["sp_cache"].note_price_batch(changes)

            topo["version"] += 1
            return topo["version"]

    # -- registrations ----------------------------------------------------
    def create_registration(
        self, topo: dict, path: list[str], label_limit: int, segments: list[Segment]
    ) -> dict:
        with self._lock:
            reg = {
                "id": _new_id(),
                "topology_id": topo["id"],
                "path": list(path),
                "label_limit": label_limit,
                "segments": [s.to_dict() for s in segments],
                "topology_version": topo["version"],
                "created_at": _now(),
                "history": [],
            }
            topo["registrations"][reg["id"]] = reg
            return reg

    def get_registration(self, topo: dict, registration_id: str) -> Optional[dict]:
        return topo["registrations"].get(registration_id)

    def list_registrations(self, topo: dict) -> list[dict]:
        return list(topo["registrations"].values())

    def append_history(self, reg: dict, entry: dict) -> None:
        with self._lock:
            reg["history"].append(entry)
