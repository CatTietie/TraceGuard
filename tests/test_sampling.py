"""Tests for backpressure sampling, deduplication, and priority-based log acceptance."""
from __future__ import annotations

import asyncio
import os
import sys
import time
from unittest.mock import patch

import pytest
import pytest_asyncio

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "services", "collector"))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "shared"))

os.environ["DB_PATH"] = "test_sampling.db"

from traceguard_common.schemas import LogEntry


def _make_entry(level: str = "INFO", service: str = "test-svc", message: str = "test message") -> LogEntry:
    return LogEntry(
        timestamp="2026-06-10T12:00:00Z",
        trace_id="trace-001",
        span_id="span-001",
        service=service,
        level=level,
        message=message,
    )


@pytest.fixture(scope="session")
def event_loop():
    loop = asyncio.new_event_loop()
    yield loop
    loop.close()


@pytest_asyncio.fixture(scope="session")
async def _init_services():
    db_path = "test_sampling.db"
    if os.path.exists(db_path):
        os.remove(db_path)
    from services.collector.db import init_db, close_db
    from services.collector.batch_writer import start_writer, stop_writer
    await init_db()
    await start_writer()
    yield
    await stop_writer()
    await close_db()


@pytest_asyncio.fixture(autouse=True)
async def reset_sampling(_init_services):
    from services.collector.sampling import reset_stats
    reset_stats()
    yield


class TestBackpressureLevels:
    @pytest.mark.asyncio
    async def test_normal_mode_accepts_all(self):
        from services.collector.sampling import should_accept, get_stats

        with patch("services.collector.sampling.get_queue_usage", return_value=0.3):
            for i in range(10):
                accepted, _ = should_accept(_make_entry("INFO", message=f"msg-{i}"))
                assert accepted

            stats = get_stats()
            assert stats["level"] == "NORMAL"

    @pytest.mark.asyncio
    async def test_sampling_mode_prioritizes_error(self):
        from services.collector.sampling import should_accept, get_stats, reset_stats

        with patch("services.collector.sampling.get_queue_usage", return_value=0.7):
            reset_stats()
            error_accepted = 0
            info_accepted = 0
            for i in range(100):
                accepted, _ = should_accept(_make_entry("ERROR", message=f"error-{i}"))
                if accepted:
                    error_accepted += 1
            for i in range(100):
                accepted, _ = should_accept(_make_entry("INFO", message=f"info-{i}"))
                if accepted:
                    info_accepted += 1

            assert error_accepted == 100
            assert info_accepted < 100
            stats = get_stats()
            assert stats["level"] == "SAMPLING"

    @pytest.mark.asyncio
    async def test_critical_mode_blocks_info(self):
        from services.collector.sampling import should_accept, get_stats, reset_stats

        with patch("services.collector.sampling.get_queue_usage", return_value=0.85):
            reset_stats()
            info_accepted = 0
            for i in range(100):
                accepted, _ = should_accept(_make_entry("INFO", message=f"info-{i}"))
                if accepted:
                    info_accepted += 1

            assert info_accepted == 0
            stats = get_stats()
            assert stats["level"] == "CRITICAL"

    @pytest.mark.asyncio
    async def test_critical_mode_passes_error(self):
        from services.collector.sampling import should_accept, get_stats, reset_stats

        with patch("services.collector.sampling.get_queue_usage", return_value=0.85):
            reset_stats()
            error_accepted = 0
            for i in range(100):
                accepted, _ = should_accept(_make_entry("ERROR", message=f"error-{i}"))
                if accepted:
                    error_accepted += 1

            assert error_accepted == 100

    @pytest.mark.asyncio
    async def test_recovery_to_normal(self):
        from services.collector.sampling import should_accept, get_stats, reset_stats

        with patch("services.collector.sampling.get_queue_usage", return_value=0.85):
            reset_stats()
            should_accept(_make_entry("ERROR", message="trigger-critical"))
            assert get_stats()["level"] == "CRITICAL"

        with patch("services.collector.sampling.get_queue_usage", return_value=0.3):
            should_accept(_make_entry("INFO", message="recovery-msg"))
            assert get_stats()["level"] == "NORMAL"


class TestDeduplication:
    @pytest.mark.asyncio
    async def test_dedup_blocks_duplicates(self):
        from services.collector.sampling import should_accept, get_stats, reset_stats

        with patch("services.collector.sampling.get_queue_usage", return_value=0.3):
            reset_stats()
            accepted, _ = should_accept(_make_entry("ERROR", message="same error"))
            assert accepted

            for _ in range(9):
                accepted, _ = should_accept(_make_entry("ERROR", message="same error"))
                assert not accepted

            stats = get_stats()
            assert stats["accepted"] == 1
            assert stats["deduplicated"] == 9

    @pytest.mark.asyncio
    async def test_dedup_different_messages_pass(self):
        from services.collector.sampling import should_accept, get_stats, reset_stats

        with patch("services.collector.sampling.get_queue_usage", return_value=0.3):
            reset_stats()
            for i in range(5):
                accepted, _ = should_accept(_make_entry("ERROR", message=f"unique error {i}"))
                assert accepted

            stats = get_stats()
            assert stats["accepted"] == 5
            assert stats["deduplicated"] == 0

    @pytest.mark.asyncio
    async def test_dedup_summary_on_window_expiry(self):
        from services.collector.sampling import should_accept, _flush_expired_dedup, _dedup_store, reset_stats
        import services.collector.sampling as sampling

        with patch("services.collector.sampling.get_queue_usage", return_value=0.3):
            reset_stats()
            should_accept(_make_entry("ERROR", message="repeated error"))
            for _ in range(4):
                should_accept(_make_entry("ERROR", message="repeated error"))

            key = list(sampling._dedup_store.keys())[0]
            sampling._dedup_store[key].first_seen = time.monotonic() - 20

            with patch("services.collector.sampling.enqueue") as mock_enqueue:
                mock_enqueue.return_value = True
                await _flush_expired_dedup()
                mock_enqueue.assert_called_once()
                summary_entry = mock_enqueue.call_args[0][0]
                assert summary_entry.metadata["_dedup_count"] == 5
                assert summary_entry.metadata["_dedup_window_s"] == sampling.DEDUP_WINDOW_S

    @pytest.mark.asyncio
    async def test_dedup_different_services_not_merged(self):
        from services.collector.sampling import should_accept, get_stats, reset_stats

        with patch("services.collector.sampling.get_queue_usage", return_value=0.3):
            reset_stats()
            accepted1, _ = should_accept(_make_entry("ERROR", service="svc-a", message="same error"))
            accepted2, _ = should_accept(_make_entry("ERROR", service="svc-b", message="same error"))
            assert accepted1
            assert accepted2

            stats = get_stats()
            assert stats["accepted"] == 2
            assert stats["deduplicated"] == 0


class TestUrgentBypass:
    @pytest.mark.asyncio
    async def test_urgent_bypasses_critical(self):
        from services.collector.sampling import should_accept, reset_stats

        with patch("services.collector.sampling.get_queue_usage", return_value=0.9):
            reset_stats()
            entry = _make_entry("INFO", message="urgent info")
            entry.metadata["_urgent"] = True
            accepted, _ = should_accept(entry)
            assert accepted


class TestIntegrationFlood:
    @pytest.mark.asyncio
    async def test_flood_error_priority(self):
        """5000 INFO + 1000 ERROR at 82% queue usage — ERROR rate 100%, INFO rate 0%."""
        from services.collector.sampling import should_accept, get_stats, reset_stats

        with patch("services.collector.sampling.get_queue_usage", return_value=0.82):
            reset_stats()

            info_accepted = 0
            for i in range(5000):
                accepted, _ = should_accept(_make_entry("INFO", message=f"info log entry number {i}"))
                if accepted:
                    info_accepted += 1

            error_accepted = 0
            for i in range(1000):
                accepted, _ = should_accept(_make_entry("ERROR", message=f"error log entry number {i}"))
                if accepted:
                    error_accepted += 1

            stats = get_stats()
            assert stats["level"] == "CRITICAL"

            error_rate = error_accepted / 1000
            assert error_rate == 1.0, f"ERROR pass rate should be 100%, got {error_rate:.1%}"

            info_rate = info_accepted / 5000
            assert info_rate == 0.0, f"INFO pass rate should be 0% in CRITICAL, got {info_rate:.1%}"

            assert stats["rejected"] > 0

    @pytest.mark.asyncio
    async def test_flood_with_dedup(self):
        """50 copies of same error → 1 accepted + 49 deduplicated."""
        from services.collector.sampling import should_accept, get_stats, reset_stats

        with patch("services.collector.sampling.get_queue_usage", return_value=0.5):
            reset_stats()

            accepted_count = 0
            for _ in range(50):
                accepted, _ = should_accept(
                    _make_entry("ERROR", message="NullPointerException in PaymentService.process")
                )
                if accepted:
                    accepted_count += 1

            stats = get_stats()
            assert accepted_count == 1
            assert stats["deduplicated"] == 49
            assert stats["accepted"] == 1
