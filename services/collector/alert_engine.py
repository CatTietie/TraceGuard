from __future__ import annotations

import asyncio
import json
import logging
import time
from typing import Any

from .db import get_writer

logger = logging.getLogger(__name__)

_task: asyncio.Task | None = None
_running: bool = False
CHECK_INTERVAL_S = 30

_subscribers: set[asyncio.Queue] = set()


def subscribe() -> asyncio.Queue:
    q: asyncio.Queue = asyncio.Queue(maxsize=256)
    _subscribers.add(q)
    return q


def unsubscribe(q: asyncio.Queue) -> None:
    _subscribers.discard(q)


async def _broadcast(event: dict[str, Any]) -> None:
    for q in list(_subscribers):
        try:
            q.put_nowait(event)
        except asyncio.QueueFull:
            logger.warning("WebSocket subscriber queue full, dropping event")


async def _record_child_alert(conn, child_device: str, parent_event: dict, now: str) -> None:
    await conn.execute(
        """INSERT INTO alert_events (rule_id, service, count, window_start, window_end, triggered_at)
           VALUES (?, ?, ?, ?, ?, ?)""",
        (
            parent_event["rule_id"],
            child_device,
            parent_event["count"],
            parent_event["window_start"],
            now,
            now,
        ),
    )


async def _propagate_to_children(conn, parent_event: dict, now: str) -> None:
    """Propagate derived alerts to all child devices.

    Per-device isolation: if one child's record fails, log and continue
    so remaining children still get notified.
    """
    cursor = await conn.execute(
        "SELECT DISTINCT service FROM logs WHERE service LIKE ?",
        (f"{parent_event['service']}/%",),
    )
    children = [row["service"] for row in await cursor.fetchall()]

    failed_devices: list[str] = []
    for child_device in children:
        try:
            await _record_child_alert(conn, child_device, parent_event, now)
            await _broadcast({
                "type": "child_alert",
                "parent_service": parent_event["service"],
                "child_device": child_device,
                "rule_id": parent_event["rule_id"],
                "count": parent_event["count"],
                "triggered_at": now,
            })
        except Exception as e:
            failed_devices.append(child_device)
            logger.error(
                f"Alert propagation failed for child device '{child_device}': {e}",
                exc_info=True,
            )
            continue

    if failed_devices:
        logger.warning(
            f"Alert propagation completed with {len(failed_devices)} failures "
            f"out of {len(children)} children: {failed_devices}"
        )

    if children and not failed_devices:
        await conn.commit()
    elif children:
        try:
            await conn.commit()
        except Exception as e:
            logger.error(f"Commit after partial propagation failed: {e}")


async def _check_alerts() -> None:
    conn = get_writer()
    cursor = await conn.execute("SELECT * FROM alert_rules WHERE enabled = 1")
    rules = await cursor.fetchall()

    now = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())

    for rule in rules:
        window_start = time.strftime(
            "%Y-%m-%dT%H:%M:%SZ",
            time.gmtime(time.time() - rule["window_seconds"]),
        )
        query = """SELECT COUNT(*) as cnt FROM logs
                   WHERE level = ? AND timestamp >= ?"""
        params: list = [rule["level"], window_start]
        if rule["service"]:
            query += " AND service = ?"
            params.append(rule["service"])

        cursor = await conn.execute(query, params)
        row = await cursor.fetchone()
        count = row["cnt"] if row else 0

        if count >= rule["threshold"]:
            await conn.execute(
                """INSERT INTO alert_events (rule_id, service, count, window_start, window_end, triggered_at)
                   VALUES (?, ?, ?, ?, ?, ?)""",
                (rule["id"], rule["service"] or "*", count, window_start, now, now),
            )
            await conn.commit()
            logger.warning(f"Alert triggered: rule={rule['id']} count={count}")

            parent_event = {
                "rule_id": rule["id"],
                "service": rule["service"] or "*",
                "count": count,
                "window_start": window_start,
            }

            await _broadcast({
                "type": "alert",
                "rule_id": rule["id"],
                "service": rule["service"] or "*",
                "count": count,
                "window_start": window_start,
                "triggered_at": now,
            })

            await _propagate_to_children(conn, parent_event, now)


async def _alert_loop() -> None:
    global _running
    while _running:
        try:
            await _check_alerts()
        except Exception as e:
            logger.error(f"Alert engine error: {e}")
        await asyncio.sleep(CHECK_INTERVAL_S)


async def start_alert_engine() -> None:
    global _task, _running
    _running = True
    _task = asyncio.create_task(_alert_loop())


async def stop_alert_engine() -> None:
    global _running, _task
    _running = False
    if _task:
        _task.cancel()
        try:
            await _task
        except asyncio.CancelledError:
            pass
        _task = None
