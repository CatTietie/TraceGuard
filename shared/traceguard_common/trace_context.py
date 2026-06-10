from __future__ import annotations

import time
import uuid
from contextvars import ContextVar
from dataclasses import dataclass

from starlette.middleware.base import BaseHTTPMiddleware
from starlette.requests import Request
from starlette.responses import Response

from traceguard_common.schemas import LogEntry
from traceguard_common.log_client import LogClient


@dataclass
class TraceContext:
    trace_id: str
    span_id: str
    parent_span_id: str | None = None


_trace_ctx: ContextVar[TraceContext | None] = ContextVar("_trace_ctx", default=None)


def get_trace_context() -> TraceContext | None:
    return _trace_ctx.get()


def extract_or_create(headers: dict) -> TraceContext:
    trace_id = headers.get("x-trace-id", str(uuid.uuid4()))
    parent_span_id = headers.get("x-span-id")
    span_id = str(uuid.uuid4())
    return TraceContext(trace_id=trace_id, span_id=span_id, parent_span_id=parent_span_id)


def inject_headers(ctx: TraceContext) -> dict[str, str]:
    return {"x-trace-id": ctx.trace_id, "x-span-id": ctx.span_id}


class TracingMiddleware(BaseHTTPMiddleware):
    def __init__(self, app, service_name: str, collector_url: str = "http://localhost:8000"):
        super().__init__(app)
        self.service_name = service_name
        self.client = LogClient(collector_url)

    async def dispatch(self, request: Request, call_next):
        if request.url.path == "/api/health":
            return await call_next(request)

        ctx = extract_or_create(dict(request.headers))
        token = _trace_ctx.set(ctx)

        start = time.time()
        response: Response = await call_next(request)
        duration_ms = (time.time() - start) * 1000

        entry = LogEntry(
            timestamp=time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            trace_id=ctx.trace_id,
            span_id=ctx.span_id,
            parent_span_id=ctx.parent_span_id,
            service=self.service_name,
            level="ERROR" if response.status_code >= 500 else "INFO",
            method=request.method,
            path=request.url.path,
            duration_ms=round(duration_ms, 2),
            message=f"{request.method} {request.url.path} -> {response.status_code}",
        )
        await self.client.send(entry)

        _trace_ctx.reset(token)
        return response
