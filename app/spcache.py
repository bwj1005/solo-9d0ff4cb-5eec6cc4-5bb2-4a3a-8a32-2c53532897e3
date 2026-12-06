"""Per-topology shared single-source shortest-path (SSSP) cache.

The orchestrator (``plan``), registration validation (``validate_stack``)
and revalidation (``revalidate``, including the alternative stack planned
after a risky re-check) all obtain their SSSP results through the
``SPSourceCache`` attached to a topology record.  Repeated orchestration and
re-checking over shared backup hubs therefore share Dijkstra runs instead
of recomputing them on every request.

Capacity
--------
Each topology keeps at most ``max_sources`` Dijkstra *sources* (forward
sources and reverse ``distance-to-target`` sources share one LRU budget).
The cap is configurable per topology through the optional
``cache_max_sources`` field of ``POST /topologies``; when omitted it falls
back to the ``SR_SP_CACHE_MAX_SOURCES`` environment variable and finally to
:data:`DEFAULT_MAX_SOURCES`.

Coherence after a batch of re-pricing
-------------------------------------
For a cached forward result from source ``s`` with old distances ``d`` and
for every changed edge ``e = (u, v)`` with old cost ``a`` and new cost
``b`` that is reachable from ``s`` (i.e. ``u`` is in ``d``), the cache may
be reused only when BOTH

    d[u] + a > d[v]   (the edge was not tight on an old shortest path)
    d[u] + b > d[v]   (the re-priced edge is still not tight)

hold.  If this is true for every changed edge, no old shortest path used a
changed edge and no new shortest path can use one either, so the cached
distances *and* shortest-path counts remain exactly valid — even though a
naive distance-only check would have to recompute.  If any check fails
(including the case where a price decrease creates a new equal-cost
shortest path with unchanged distance), the entry is evicted and the next
request recomputes from the live graph.

The symmetric rule is applied to reverse entries (Dijkstra on the reversed
graph): an original edge ``u -> v`` becomes ``v -> u`` there.
"""
from __future__ import annotations

import os
import threading
from collections import OrderedDict
from dataclasses import dataclass
from typing import Any, Optional

DEFAULT_MAX_SOURCES = 16
ENV_MAX_SOURCES = "SR_SP_CACHE_MAX_SOURCES"

FORWARD = "forward"
REVERSE = "reverse"


def configured_max_sources() -> int:
    """Resolve the default per-topology cache capacity from the environment."""
    raw = os.environ.get(ENV_MAX_SOURCES)
    if raw is None or not raw.strip():
        return DEFAULT_MAX_SOURCES
    try:
        value = int(raw)
    except (TypeError, ValueError):
        return DEFAULT_MAX_SOURCES
    return max(1, value)


@dataclass
class CacheEntry:
    direction: str  # FORWARD | REVERSE
    source: str     # Dijkstra source node (forward: start; reverse: target)
    dist: dict[str, int]
    count: Optional[dict[str, int]] = None  # forward entries only, capped at 2


class SPSourceCache:
    """LRU-bounded, thread-safe cache of SSSP results for one topology."""

    def __init__(self, max_sources: Optional[int] = None) -> None:
        if max_sources is None:
            max_sources = configured_max_sources()
        self.max_sources = max(1, int(max_sources))
        self._entries: "OrderedDict[tuple[str, str], CacheEntry]" = OrderedDict()
        self._lock = threading.RLock()
        # Cumulative counters; price updates never reset them.
        self.cache_hits = 0
        self.compute_count = 0
        self.capacity_evictions = 0
        self.invalidated_entries = 0

    # ------------------------------------------------------------------
    # Result acquisition
    # ------------------------------------------------------------------
    def forward(
        self, graph: Any, source: str
    ) -> tuple[dict[str, int], dict[str, int]]:
        """Return ``(dist, count)`` of Dijkstra from ``source``.

        A cached entry is a hit; otherwise ``Graph.shortest_paths_from``
        runs once and the result is stored under LRU capacity.
        """
        key = (FORWARD, source)
        with self._lock:
            entry = self._entries.get(key)
            if entry is not None:
                self._entries.move_to_end(key)
                self.cache_hits += 1
                return entry.dist, entry.count  # type: ignore[return-value]

        dist, count = graph.shortest_paths_from(source)
        self._store(key, CacheEntry(FORWARD, source, dist, count))
        with self._lock:
            self.compute_count += 1
        return dist, count

    def reverse(self, graph: Any, target: str) -> dict[str, int]:
        """Return distances from every node to ``target`` (reversed Dijkstra)."""
        key = (REVERSE, target)
        with self._lock:
            entry = self._entries.get(key)
            if entry is not None:
                self._entries.move_to_end(key)
                self.cache_hits += 1
                return entry.dist

        dist = graph.distances_to(target)
        self._store(key, CacheEntry(REVERSE, target, dist, None))
        with self._lock:
            self.compute_count += 1
        return dist

    def _store(self, key: tuple[str, str], entry: CacheEntry) -> None:
        with self._lock:
            self._entries[key] = entry
            self._entries.move_to_end(key)
            while len(self._entries) > self.max_sources:
                self._entries.popitem(last=False)
                self.capacity_evictions += 1

    # ------------------------------------------------------------------
    # Coherence after a batch of cost updates
    # ------------------------------------------------------------------
    def note_price_batch(
        self, changes: list[tuple[str, str, int, int]]
    ) -> None:
        """Validate every cached entry against the just-applied batch.

        ``changes`` is a list of ``(u, v, old_cost, new_cost)`` for the
        repriced links (coalesced per directed link, with the pre-batch
        cost as ``old_cost`` and the final batch cost as ``new_cost``).
        Entries failing the reuse predicate are evicted; the next
        acquisition recomputes from the live graph.
        """
        with self._lock:
            for key in list(self._entries.keys()):
                entry = self._entries[key]
                if not self._reuse_predicate_holds(entry, changes):
                    del self._entries[key]
                    self.invalidated_entries += 1

    @staticmethod
    def _reuse_predicate_holds(
        entry: CacheEntry, changes: list[tuple[str, str, int, int]]
    ) -> bool:
        d = entry.dist
        for u, v, old_cost, new_cost in changes:
            if entry.direction == FORWARD:
                # Changed edge u -> v as seen by the forward Dijkstra source.
                if u not in d:
                    # The edge's origin is unreachable from this source, so
                    # the edge cannot participate in any SSSP result.
                    continue
                if v not in d:
                    return False  # defensive: edge existed, so this is unreachable
                if d[u] + old_cost <= d[v]:
                    return False  # tight under the old costs
                if d[u] + new_cost <= d[v]:
                    return False  # tight/cheaper under the new costs (ECMP risk)
            else:
                # Reverse Dijkstra: original edge u -> v is reversed to v -> u.
                if v not in d:
                    continue
                if u not in d:
                    return False
                if d[v] + old_cost <= d[u]:
                    return False
                if d[v] + new_cost <= d[u]:
                    return False
        return True

    # ------------------------------------------------------------------
    # Observability
    # ------------------------------------------------------------------
    def stats(self) -> dict[str, Any]:
        with self._lock:
            return {
                "max_sources": self.max_sources,
                "entry_count": len(self._entries),
                "cache_hits": self.cache_hits,
                "compute_count": self.compute_count,
                "capacity_evictions": self.capacity_evictions,
                "invalidated_entries": self.invalidated_entries,
                "entries": [
                    {"direction": entry.direction, "source": entry.source}
                    for entry in self._entries.values()
                ],
            }
