"""Programmatic dataset and column lineage graph query service."""

from collections import defaultdict, deque
from typing import Any

from sqlalchemy import desc, select

from datanexus.db.engine import get_session
from datanexus.db.models import LineageEdge


class LineageTracker:
    """Queries and aggregates source-to-gold lineage edges stored in PostgreSQL."""

    def get_lineage_graph(self, limit: int = 200) -> dict[str, Any]:
        with get_session() as session:
            rows = session.scalars(
                select(LineageEdge).order_by(desc(LineageEdge.created_at)).limit(limit)
            ).all()

        nodes_map: dict[str, dict[str, str]] = {}
        edges_dedup: dict[tuple[str, str, str], dict[str, Any]] = {}

        for row in rows:
            nodes_map[row.source_asset] = {
                "id": row.source_asset,
                "layer": row.source_layer,
            }
            nodes_map[row.target_asset] = {
                "id": row.target_asset,
                "layer": row.target_layer,
            }
            key = (row.source_asset, row.target_asset, row.transformation_name)
            if key not in edges_dedup:
                edges_dedup[key] = {
                    "source": row.source_asset,
                    "source_layer": row.source_layer,
                    "target": row.target_asset,
                    "target_layer": row.target_layer,
                    "transformation_name": row.transformation_name,
                    "transformation_type": row.transformation_type,
                    "column_mapping": row.column_mapping,
                    "last_seen": row.created_at.isoformat() if row.created_at else None,
                }

        return {
            "nodes": list(nodes_map.values()),
            "edges": list(edges_dedup.values()),
        }

    def trace_impact(self, asset_id: str) -> dict[str, Any]:
        """Return upstream ancestors and downstream dependents for a given asset."""
        graph = self.get_lineage_graph()
        forward: dict[str, list[str]] = defaultdict(list)
        reverse: dict[str, list[str]] = defaultdict(list)
        for edge in graph["edges"]:
            forward[edge["source"]].append(edge["target"])
            reverse[edge["target"]].append(edge["source"])

        def _bfs(start: str, adj: dict[str, list[str]]) -> list[str]:
            visited: set[str] = set()
            queue: deque[str] = deque(adj.get(start, []))
            ordered: list[str] = []
            while queue:
                curr = queue.popleft()
                if curr in visited:
                    continue
                visited.add(curr)
                ordered.append(curr)
                for nxt in adj.get(curr, []):
                    if nxt not in visited:
                        queue.append(nxt)
            return ordered

        return {
            "asset_id": asset_id,
            "upstream": _bfs(asset_id, reverse),
            "downstream": _bfs(asset_id, forward),
        }
