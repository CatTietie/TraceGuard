from __future__ import annotations

import re
import time
import logging

from .db import get_writer

logger = logging.getLogger(__name__)

PII_PATTERNS = {
    "credit_card": r"\b(?:\d{4}[-\s]?){3}\d{4}\b",
    "ssn": r"\b\d{3}-\d{2}-\d{4}\b",
    "email": r"\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Z|a-z]{2,}\b",
    "phone": r"\b(?:\+?1[-.\s]?)?(?:\(\d{3}\)|\d{3})[-.\s]?\d{3}[-.\s]?\d{4}\b",
    "ip_address": r"\b\d{1,3}\.\d{1,3}\.\d{1,3}\.\d{1,3}\b",
    "jwt_token": r"\beyJ[A-Za-z0-9_-]+\.eyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\b",
    "api_key": r"\b(?:api[_-]?key|token|secret)[=:]\s*['\"]?[A-Za-z0-9_-]{20,}['\"]?\b",
    "password": r"\b(?:password|passwd|pwd)[=:]\s*['\"]?[^\s'\"]{4,}['\"]?\b",
}

_compiled = {name: re.compile(pat, re.IGNORECASE) for name, pat in PII_PATTERNS.items()}


async def scan_logs(limit: int = 1000) -> dict:
    conn = get_writer()
    now = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    cursor = await conn.execute(
        "SELECT id, trace_id, service, message FROM logs ORDER BY id DESC LIMIT ?",
        (limit,),
    )
    rows = await cursor.fetchall()

    findings = []
    for row in rows:
        message = row["message"] or ""
        for pattern_name, regex in _compiled.items():
            matches = regex.findall(message)
            for match in matches:
                findings.append({
                    "log_id": row["id"],
                    "trace_id": row["trace_id"],
                    "service": row["service"],
                    "pattern_name": pattern_name,
                    "matched_text": match[:50],
                    "severity": "HIGH",
                    "scanned_at": now,
                })

    for f in findings:
        await conn.execute(
            """INSERT INTO audit_findings (log_id, trace_id, service, pattern_name, matched_text, severity, scanned_at)
               VALUES (?, ?, ?, ?, ?, ?, ?)""",
            (f["log_id"], f["trace_id"], f["service"], f["pattern_name"],
             f["matched_text"], f["severity"], f["scanned_at"]),
        )

    scan_end = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    await conn.execute(
        """INSERT INTO audit_reports (scan_start, scan_end, total_logs_scanned, findings_count, created_at)
           VALUES (?, ?, ?, ?, ?)""",
        (now, scan_end, len(rows), len(findings), scan_end),
    )
    await conn.commit()

    return {
        "total_logs_scanned": len(rows),
        "findings_count": len(findings),
        "findings": findings,
    }
