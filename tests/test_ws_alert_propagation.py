"""Tests for WebSocket error handling and alert propagation resilience."""
from __future__ import annotations

import asyncio
import json
import os
import sys

import pytest
import pytest_asyncio
import aiosqlite
from unittest.mock import patch, AsyncMock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "services", "collector"))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "shared"))

os.environ["DB_PATH"] = "test_ws_alerts.db"


@pytest.fixture(scope="session")
def event_loop():
    loop = asyncio.new_event_loop()
    yield loop
    loop.close()


@pytest_asyncio.fixture
async def db_conn():
    """Function-scoped DB setup for alert propagation tests."""
    db_path = "test_ws_alerts.db"

    from services.collector import db as db_mod
    from services.collector import batch_writer as bw_mod

    # Reset module-level state to allow reinit
    db_mod._writer_conn = None

    import aiosqlite
    db_mod._writer_conn = await aiosqlite.connect(db_path)
    db_mod._writer_conn.row_factory = aiosqlite.Row
    for stmt in db_mod.SCHEMA_STATEMENTS:
        await db_mod._writer_conn.execute(stmt)
    await db_mod._writer_conn.commit()

    await bw_mod.start_writer()
    yield db_mod.get_writer()
    await bw_mod.stop_writer()
    if db_mod._writer_conn:
        await db_mod._writer_conn.close()
        db_mod._writer_conn = None


@pytest_asyncio.fixture
async def app_ready(db_conn):
    from services.collector.main import app
    yield app


class TestWebSocketErrorHandling:
    @pytest.mark.asyncio
    async def test_malformed_json_logged_not_silenced(self, app_ready):
        """Sending invalid JSON must log an error and respond with error detail, not silently drop."""
        from starlette.testclient import TestClient

        with TestClient(app_ready, raise_server_exceptions=False) as client:
            with client.websocket_connect("/ws/alerts") as ws:
                ws.send_text("not valid json {{{")
                resp = ws.receive_json()
                assert resp["error"] == "invalid JSON"
                assert "detail" in resp

    @pytest.mark.asyncio
    async def test_processing_exception_logged_not_silenced(self, app_ready):
        """If message handler raises, error must be logged and client gets an error response."""
        from starlette.testclient import TestClient

        with patch(
            "services.collector.routes.ws._handle_client_message",
            side_effect=RuntimeError("simulated crash"),
        ):
            with TestClient(app_ready, raise_server_exceptions=False) as client:
                with client.websocket_connect("/ws/alerts") as ws:
                    ws.send_text('{"type": "ping"}')
                    resp = ws.receive_json()
                    assert resp["error"] == "processing_failed"
                    assert "simulated crash" in resp["detail"]

    @pytest.mark.asyncio
    async def test_valid_message_ping_pong(self, app_ready):
        """Normal ping/pong flow works correctly."""
        from starlette.testclient import TestClient

        with TestClient(app_ready) as client:
            with client.websocket_connect("/ws/alerts") as ws:
                ws.send_text('{"type": "ping"}')
                resp = ws.receive_json()
                assert resp == {"type": "pong"}


class TestAlertPropagation:
    @pytest.mark.asyncio
    async def test_propagation_continues_after_child_failure(self, db_conn):
        """If one child device record fails, the rest still get their alerts."""
        from services.collector.alert_engine import _propagate_to_children

        conn = db_conn

        for svc in ["gateway/device-a", "gateway/device-b", "gateway/device-c"]:
            await conn.execute(
                """INSERT INTO logs (timestamp, trace_id, span_id, service, level, message)
                   VALUES ('2026-06-10T00:00:00Z', 'trace-x', 'span-x', ?, 'INFO', 'test')""",
                (svc,),
            )
        await conn.commit()

        parent_event = {
            "rule_id": 1,
            "service": "gateway",
            "count": 15,
            "window_start": "2026-06-10T00:00:00Z",
        }

        call_count = {"value": 0}

        from services.collector import alert_engine
        original_record = alert_engine._record_child_alert

        async def _failing_record(conn, child_device, parent_event, now):
            call_count["value"] += 1
            if child_device == "gateway/device-b":
                raise RuntimeError("Simulated DB write failure for device-b")
            await original_record(conn, child_device, parent_event, now)

        with patch.object(alert_engine, "_record_child_alert", side_effect=_failing_record):
            await _propagate_to_children(conn, parent_event, "2026-06-10T01:00:00Z")

        assert call_count["value"] == 3

        cursor = await conn.execute(
            "SELECT service FROM alert_events WHERE service LIKE 'gateway/%' ORDER BY service"
        )
        rows = await cursor.fetchall()
        services_alerted = [r["service"] for r in rows]
        assert "gateway/device-a" in services_alerted
        assert "gateway/device-c" in services_alerted
        assert "gateway/device-b" not in services_alerted

    @pytest.mark.asyncio
    async def test_propagation_no_children_no_error(self, db_conn):
        """If a service has no children, propagation completes without error."""
        from services.collector.alert_engine import _propagate_to_children

        parent_event = {
            "rule_id": 99,
            "service": "nonexistent-parent",
            "count": 5,
            "window_start": "2026-06-10T00:00:00Z",
        }
        await _propagate_to_children(db_conn, parent_event, "2026-06-10T01:00:00Z")

    @pytest.mark.asyncio
    async def test_broadcast_reaches_subscriber(self, db_conn):
        """Alert broadcast delivers events to WebSocket subscribers."""
        from services.collector.alert_engine import subscribe, unsubscribe, _broadcast

        queue = subscribe()
        try:
            await _broadcast({"type": "alert", "rule_id": 1})
            event = queue.get_nowait()
            assert event["type"] == "alert"
            assert event["rule_id"] == 1
        finally:
            unsubscribe(queue)
