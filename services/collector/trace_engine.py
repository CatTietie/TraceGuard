from __future__ import annotations

from traceguard_common.schemas import SpanNode, TraceTree


def build_trace_tree(rows: list[dict]) -> TraceTree:
    nodes: dict[str, SpanNode] = {}
    for row in rows:
        node = SpanNode(
            span_id=row["span_id"],
            parent_span_id=row.get("parent_span_id"),
            service=row["service"],
            method=row.get("method", ""),
            path=row.get("path", ""),
            duration_ms=row.get("duration_ms"),
            timestamp=row.get("timestamp", ""),
            message=row.get("message", ""),
            level=row.get("level", "INFO"),
        )
        nodes[node.span_id] = node

    root: SpanNode | None = None
    for node in nodes.values():
        if node.parent_span_id and node.parent_span_id in nodes:
            parent = nodes[node.parent_span_id]
            parent.children.append(node)
            node.depth = parent.depth + 1
        elif not node.parent_span_id:
            root = node

    if root is None and nodes:
        root = next(iter(nodes.values()))

    services = set(n.service for n in nodes.values())
    errors = sum(1 for n in nodes.values() if n.level == "ERROR")
    total_duration = max((n.duration_ms or 0.0 for n in nodes.values()), default=0.0)

    trace_id = rows[0]["trace_id"] if rows else ""
    return TraceTree(
        trace_id=trace_id,
        root=root,
        spans=list(nodes.values()),
        total_duration_ms=total_duration,
        service_count=len(services),
        span_count=len(nodes),
        error_count=errors,
    )
