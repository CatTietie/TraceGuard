from __future__ import annotations

from fastapi import APIRouter

from ..audit_engine import scan_logs
from ..db import get_reader, release_reader

router = APIRouter()


@router.post("/api/audit/scan")
async def run_audit_scan(limit: int = 1000):
    result = await scan_logs(limit)
    return result


@router.get("/api/audit/reports")
async def list_reports(limit: int = 20):
    conn = await get_reader()
    try:
        cursor = await conn.execute(
            "SELECT * FROM audit_reports ORDER BY id DESC LIMIT ?", (limit,)
        )
        return [dict(r) for r in await cursor.fetchall()]
    finally:
        await release_reader(conn)


@router.get("/api/audit/findings")
async def list_findings(limit: int = 100):
    conn = await get_reader()
    try:
        cursor = await conn.execute(
            "SELECT * FROM audit_findings ORDER BY id DESC LIMIT ?", (limit,)
        )
        return [dict(r) for r in await cursor.fetchall()]
    finally:
        await release_reader(conn)
