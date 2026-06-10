from __future__ import annotations

from datetime import datetime
from typing import Any

from pydantic import BaseModel, Field


class LogEntry(BaseModel):
    timestamp: str = Field(...)
    trace_id: str
    span_id: str
    parent_span_id: str | None = None
    service: str
    level: str = Field(..., pattern=r"^(INFO|WARN|ERROR|DEBUG)$")
    method: str = ""
    path: str = ""
    duration_ms: float | None = None
    message: str
    metadata: dict[str, Any] = Field(default_factory=dict)


class SpanNode(BaseModel):
    span_id: str
    parent_span_id: str | None = None
    service: str
    method: str = ""
    path: str = ""
    duration_ms: float | None = None
    timestamp: str = ""
    message: str = ""
    level: str = "INFO"
    children: list[SpanNode] = Field(default_factory=list)
    depth: int = 0


class TraceTree(BaseModel):
    trace_id: str
    root: SpanNode | None = None
    spans: list[SpanNode] = Field(default_factory=list)
    total_duration_ms: float = 0.0
    service_count: int = 0
    span_count: int = 0
    error_count: int = 0


class AuditFinding(BaseModel):
    id: int = 0
    log_id: int = 0
    trace_id: str = ""
    service: str = ""
    pattern_name: str = ""
    matched_text: str = ""
    severity: str = "HIGH"
    scanned_at: str = ""


class AuditReport(BaseModel):
    id: int = 0
    scan_start: str = ""
    scan_end: str = ""
    total_logs_scanned: int = 0
    findings_count: int = 0
    findings: list[AuditFinding] = Field(default_factory=list)
    created_at: str = ""


class AlertRule(BaseModel):
    id: int = 0
    service: str | None = None
    level: str = "ERROR"
    threshold: int = 10
    window_seconds: int = 60
    enabled: bool = True


class AlertEvent(BaseModel):
    id: int = 0
    rule_id: int = 0
    service: str = ""
    count: int = 0
    window_start: str = ""
    window_end: str = ""
    triggered_at: str = ""
