from __future__ import annotations

import json

from fastapi import APIRouter

from ..db import get_reader, release_reader
from ..trace_engine import build_trace_tree

router = APIRouter()


@router.get("/api/logs/search")
async def search_logs(q: str = "", service: str = "", level: str = "", limit: int = 100):
    conn = await get_reader()
    try:
        if q:
            cursor = await conn.execute(
                """SELECT logs.* FROM logs_fts
                   JOIN logs ON logs.id = logs_fts.rowid
                   WHERE logs_fts MATCH ?
                   ORDER BY logs.timestamp DESC LIMIT ?""",
                (q, limit),
            )
        else:
            query = "SELECT * FROM logs WHERE 1=1"
            params: list = []
            if service:
                query += " AND service = ?"
                params.append(service)
            if level:
                query += " AND level = ?"
                params.append(level)
            query += " ORDER BY timestamp DESC LIMIT ?"
            params.append(limit)
            cursor = await conn.execute(query, params)

        rows = await cursor.fetchall()
        results = []
        for row in rows:
            d = dict(row)
            if "metadata" in d and isinstance(d["metadata"], str):
                d["metadata"] = json.loads(d["metadata"])
            results.append(d)
        return results
    finally:
        await release_reader(conn)


@router.get("/api/traces/{trace_id}")
async def get_trace(trace_id: str):
    conn = await get_reader()
    try:
        cursor = await conn.execute(
            "SELECT * FROM logs WHERE trace_id = ? ORDER BY timestamp",
            (trace_id,),
        )
        rows = await cursor.fetchall()
        if not rows:
            return {"trace_id": trace_id, "spans": []}
        row_dicts = [dict(r) for r in rows]
        tree = build_trace_tree(row_dicts)
        return tree.model_dump()
    finally:
        await release_reader(conn)
