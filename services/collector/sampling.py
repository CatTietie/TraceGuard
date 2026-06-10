from __future__ import annotations

import asyncio
import os
import random
import time
import uuid
from dataclasses import dataclass, field
from enum import Enum

from traceguard_common.schemas import LogEntry

from .batch_writer import enqueue, get_queue_usage

SAMPLING_THRESHOLD: float = float(os.environ.get("SAMPLING_THRESHOLD", "0.6"))
CRITICAL_THRESHOLD: float = float(os.environ.get("CRITICAL_THRESHOLD", "0.8"))
RECOVERY_THRESHOLD: float = float(os.environ.get("RECOVERY_THRESHOLD", "0.4"))
DEDUP_WINDOW_S: float = float(os.environ.get("DEDUP_WINDOW_S", "10"))

SAMPLING_RATES: dict[str, dict[str, float]] = {
    "SAMPLING": {"ERROR": 1.0, "WARN": 1.0, "INFO": 0.3, "DEBUG": 0.1},
    "CRITICAL": {"ERROR": 1.0, "WARN": 0.5, "INFO": 0.0, "DEBUG": 0.0},
}


class BackpressureLevel(Enum):
    NORMAL = "NORMAL"
    SAMPLING = "SAMPLING"
    CRITICAL = "CRITICAL"


@dataclass
class DedupEntry:
    entry: LogEntry
    count: int = field(default=1)
    first_seen: float = field(default_factory=time.monotonic)


@dataclass
class SamplingStats:
    accepted: int = 0
    rejected: int = 0
    deduplicated: int = 0


_level: BackpressureLevel = BackpressureLevel.NORMAL
_dedup_store: dict[str, DedupEntry] = {}
_stats: SamplingStats = SamplingStats()
_cleanup_task: asyncio.Task | None = None
_running: bool = False


def _update_level() -> None:
    global _level
    usage = get_queue_usage()
    if _level == BackpressureLevel.NORMAL:
        if usage >= CRITICAL_THRESHOLD:
            _level = BackpressureLevel.CRITICAL
        elif usage >= SAMPLING_THRESHOLD:
            _level = BackpressureLevel.SAMPLING
    elif _level == BackpressureLevel.SAMPLING:
        if usage >= CRITICAL_THRESHOLD:
            _level = BackpressureLevel.CRITICAL
        elif usage <= RECOVERY_THRESHOLD:
            _level = BackpressureLevel.NORMAL
    elif _level == BackpressureLevel.CRITICAL:
        if usage <= RECOVERY_THRESHOLD:
            _level = BackpressureLevel.NORMAL
        elif usage <= SAMPLING_THRESHOLD:
            _level = BackpressureLevel.SAMPLING


def _dedup_key(entry: LogEntry) -> str:
    return f"{entry.service}:{entry.level}:{entry.message[:64]}"


def _should_sample(entry: LogEntry) -> bool:
    rates = SAMPLING_RATES.get(_level.value)
    if rates is None:
        return True
    rate = rates.get(entry.level, 0.0)
    return random.random() < rate


def should_accept(entry: LogEntry) -> tuple[bool, LogEntry | None]:
    """Determine whether to accept a log entry.

    Returns (accepted, entry_to_enqueue). If accepted is False the caller
    should not enqueue. If accepted is True, entry_to_enqueue may be the
    original or a modified copy.
    """
    global _stats

    _update_level()

    if entry.metadata.get("_urgent"):
        _stats.accepted += 1
        return (True, entry)

    if _level == BackpressureLevel.NORMAL:
        key = _dedup_key(entry)
        now = time.monotonic()
        existing = _dedup_store.get(key)
        if existing and (now - existing.first_seen) < DEDUP_WINDOW_S:
            existing.count += 1
            _stats.deduplicated += 1
            return (False, None)
        _dedup_store[key] = DedupEntry(entry=entry, first_seen=now)
        _stats.accepted += 1
        return (True, entry)

    key = _dedup_key(entry)
    now = time.monotonic()
    existing = _dedup_store.get(key)
    if existing and (now - existing.first_seen) < DEDUP_WINDOW_S:
        existing.count += 1
        _stats.deduplicated += 1
        return (False, None)

    if not _should_sample(entry):
        _stats.rejected += 1
        return (False, None)

    _dedup_store[key] = DedupEntry(entry=entry, first_seen=now)
    _stats.accepted += 1
    return (True, entry)


async def _flush_expired_dedup() -> None:
    now = time.monotonic()
    expired_keys = [
        k for k, v in _dedup_store.items()
        if (now - v.first_seen) >= DEDUP_WINDOW_S
    ]
    for key in expired_keys:
        de = _dedup_store.pop(key)
        if de.count > 1:
            summary = LogEntry(
                timestamp=de.entry.timestamp,
                trace_id=str(uuid.uuid4()),
                span_id=str(uuid.uuid4()).replace("-", "")[:16],
                parent_span_id=None,
                service=de.entry.service,
                level=de.entry.level,
                method="",
                path="",
                message=de.entry.message,
                metadata={
                    "_dedup_count": de.count,
                    "_dedup_window_s": DEDUP_WINDOW_S,
                    "_dedup_first_ts": de.entry.timestamp,
                },
            )
            await enqueue(summary)


async def _cleanup_loop() -> None:
    global _running
    while _running:
        await asyncio.sleep(DEDUP_WINDOW_S / 2)
        await _flush_expired_dedup()


async def start_sampling() -> None:
    global _cleanup_task, _running
    _running = True
    _cleanup_task = asyncio.create_task(_cleanup_loop())


async def stop_sampling() -> None:
    global _running, _cleanup_task
    _running = False
    if _cleanup_task:
        _cleanup_task.cancel()
        try:
            await _cleanup_task
        except asyncio.CancelledError:
            pass
        _cleanup_task = None


def get_stats() -> dict:
    usage = get_queue_usage()
    return {
        "level": _level.value,
        "accepted": _stats.accepted,
        "rejected": _stats.rejected,
        "deduplicated": _stats.deduplicated,
        "queue_usage": usage,
    }


def reset_stats() -> None:
    global _stats, _level, _dedup_store
    _stats = SamplingStats()
    _level = BackpressureLevel.NORMAL
    _dedup_store = {}
