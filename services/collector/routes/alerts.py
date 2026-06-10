from __future__ import annotations

from fastapi import APIRouter, HTTPException

from traceguard_common.schemas import AlertRule

from ..db import get_writer, get_reader, release_reader

router = APIRouter()


@router.post("/api/alerts/rules")
async def create_rule(rule: AlertRule):
    conn = get_writer()
    cursor = await conn.execute(
        """INSERT INTO alert_rules (service, level, threshold, window_seconds, enabled)
           VALUES (?, ?, ?, ?, ?)""",
        (rule.service, rule.level, rule.threshold, rule.window_seconds, int(rule.enabled)),
    )
    await conn.commit()
    return {"id": cursor.lastrowid, **rule.model_dump()}


@router.get("/api/alerts/rules")
async def list_rules():
    conn = await get_reader()
    try:
        cursor = await conn.execute("SELECT * FROM alert_rules")
        return [dict(r) for r in await cursor.fetchall()]
    finally:
        await release_reader(conn)


@router.delete("/api/alerts/rules/{rule_id}")
async def delete_rule(rule_id: int):
    conn = get_writer()
    await conn.execute("DELETE FROM alert_rules WHERE id = ?", (rule_id,))
    await conn.commit()
    return {"status": "deleted"}


@router.get("/api/alerts/events")
async def list_events(limit: int = 50):
    conn = await get_reader()
    try:
        cursor = await conn.execute(
            "SELECT * FROM alert_events ORDER BY id DESC LIMIT ?", (limit,)
        )
        return [dict(r) for r in await cursor.fetchall()]
    finally:
        await release_reader(conn)


@router.post("/api/alerts/check")
async def manual_check():
    from ..alert_engine import _check_alerts
    await _check_alerts()
    return {"status": "checked"}
