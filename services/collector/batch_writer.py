from __future__ import annotations

import asyncio
import json
import logging
import time

from traceguard_common.schemas import LogEntry

from .db import get_writer

logger = logging.getLogger(__name__)

BATCH_SIZE: int = int(__import__("os").environ.get("BATCH_SIZE", "500"))
BATCH_TIMEOUT_MS: int = int(__import__("os").environ.get("BATCH_TIMEOUT_MS", "100"))
QUEUE_MAXSIZE: int = 10000
ENQUEUE_TIMEOUT_S: float = float(__import__("os").environ.get("ENQUEUE_TIMEOUT_S", "5"))

_queue: asyncio.Queue[LogEntry] = asyncio.Queue(maxsize=QUEUE_MAXSIZE)
_running = False
_task: asyncio.Task | None = None


def get_queue_usage() -> float:
    return _queue.qsize() / QUEUE_MAXSIZE


async def enqueue(entry: LogEntry) -> bool:
    try:
        await asyncio.wait_for(_queue.put(entry), timeout=ENQUEUE_TIMEOUT_S)
        return True
    except (asyncio.TimeoutError, asyncio.QueueFull):
        logger.error("Queue full, entry dropped")
        return False


async def _flush(batch: list[LogEntry]) -> None:
    conn = get_writer()
    rows = [
        (
            e.timestamp,
            e.trace_id,
            e.span_id,
            e.parent_span_id,
            e.service,
            e.level,
            e.method,
            e.path,
            e.duration_ms,
            e.message,
            json.dumps(e.metadata),
        )
        for e in batch
    ]
    await conn.executemany(
        """INSERT INTO logs (timestamp, trace_id, span_id, parent_span_id,
           service, level, method, path, duration_ms, message, metadata)
           VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
        rows,
    )
    await conn.commit()


async def _writer_loop() -> None:
    global _running
    _running = True
    while _running:
        batch: list[LogEntry] = []
        deadline = time.monotonic() + BATCH_TIMEOUT_MS / 1000.0
        try:
            while len(batch) < BATCH_SIZE:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                try:
                    entry = await asyncio.wait_for(_queue.get(), timeout=remaining)
                    batch.append(entry)
                except asyncio.TimeoutError:
                    break
            if batch:
                await _flush(batch)
        except Exception as e:
            logger.error(f"Writer loop error: {e}")
            await asyncio.sleep(0.1)


async def start_writer() -> asyncio.Task:
    global _task, _running, _queue
    _queue = asyncio.Queue(maxsize=QUEUE_MAXSIZE)
    _running = True
    _task = asyncio.create_task(_writer_loop())
    return _task


async def stop_writer() -> None:
    global _running, _task
    _running = False
    if _task:
        _task.cancel()
        try:
            await _task
        except asyncio.CancelledError:
            pass
        _task = None


async def flush_all() -> None:
    batch: list[LogEntry] = []
    while not _queue.empty():
        try:
            batch.append(_queue.get_nowait())
        except asyncio.QueueEmpty:
            break
    if batch:
        await _flush(batch)
