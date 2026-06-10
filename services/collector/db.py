from __future__ import annotations

import aiosqlite
import asyncio
import logging
import os

logger = logging.getLogger(__name__)

DB_PATH: str = os.environ.get("DB_PATH", "data/traceguard.db")

SCHEMA_STATEMENTS = [
    """CREATE TABLE IF NOT EXISTS logs (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        timestamp TEXT NOT NULL,
        trace_id TEXT NOT NULL,
        span_id TEXT NOT NULL,
        parent_span_id TEXT,
        service TEXT NOT NULL,
        level TEXT NOT NULL,
        method TEXT DEFAULT '',
        path TEXT DEFAULT '',
        duration_ms REAL,
        message TEXT DEFAULT '',
        metadata TEXT DEFAULT '{}'
    )""",
    "CREATE INDEX IF NOT EXISTS idx_logs_trace_id ON logs(trace_id)",
    "CREATE INDEX IF NOT EXISTS idx_logs_service ON logs(service)",
    "CREATE INDEX IF NOT EXISTS idx_logs_level ON logs(level)",
    "CREATE INDEX IF NOT EXISTS idx_logs_timestamp ON logs(timestamp)",
    "CREATE INDEX IF NOT EXISTS idx_logs_service_level_ts ON logs(service, level, timestamp)",
    """CREATE VIRTUAL TABLE IF NOT EXISTS logs_fts USING fts5(
        message, service, trace_id, content=logs, content_rowid=id, tokenize=porter
    )""",
    """CREATE TRIGGER IF NOT EXISTS logs_ai AFTER INSERT ON logs BEGIN
        INSERT INTO logs_fts(rowid, message, service, trace_id)
        VALUES (new.id, new.message, new.service, new.trace_id);
    END""",
    """CREATE TABLE IF NOT EXISTS alert_rules (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        service TEXT,
        level TEXT DEFAULT 'ERROR',
        threshold INTEGER DEFAULT 10,
        window_seconds INTEGER DEFAULT 60,
        enabled INTEGER DEFAULT 1
    )""",
    """CREATE TABLE IF NOT EXISTS alert_events (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        rule_id INTEGER NOT NULL,
        service TEXT NOT NULL,
        count INTEGER NOT NULL,
        window_start TEXT NOT NULL,
        window_end TEXT NOT NULL,
        triggered_at TEXT NOT NULL
    )""",
    """CREATE TABLE IF NOT EXISTS audit_findings (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        log_id INTEGER,
        trace_id TEXT,
        service TEXT,
        pattern_name TEXT,
        matched_text TEXT,
        severity TEXT DEFAULT 'HIGH',
        scanned_at TEXT
    )""",
    """CREATE TABLE IF NOT EXISTS audit_reports (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        scan_start TEXT,
        scan_end TEXT,
        total_logs_scanned INTEGER DEFAULT 0,
        findings_count INTEGER DEFAULT 0,
        created_at TEXT
    )""",
]

_writer_conn: aiosqlite.Connection | None = None
_reader_semaphore = asyncio.Semaphore(30)


async def init_db() -> None:
    global _writer_conn
    os.makedirs(os.path.dirname(DB_PATH) or ".", exist_ok=True)
    _writer_conn = await aiosqlite.connect(DB_PATH)
    _writer_conn.row_factory = aiosqlite.Row
    for stmt in SCHEMA_STATEMENTS:
        await _writer_conn.execute(stmt)
    await _writer_conn.commit()
    logger.info(f"Database initialized at {DB_PATH}")


def get_writer() -> aiosqlite.Connection:
    if _writer_conn is None:
        raise RuntimeError("Database not initialized")
    return _writer_conn


async def get_reader() -> aiosqlite.Connection:
    await _reader_semaphore.acquire()
    conn = await aiosqlite.connect(DB_PATH)
    conn.row_factory = aiosqlite.Row
    return conn


async def release_reader(conn: aiosqlite.Connection) -> None:
    await conn.close()
    _reader_semaphore.release()


async def close_db() -> None:
    global _writer_conn
    if _writer_conn:
        await _writer_conn.close()
        _writer_conn = None
