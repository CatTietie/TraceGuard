from __future__ import annotations

import logging

import httpx

from traceguard_common.schemas import LogEntry

logger = logging.getLogger(__name__)


class LogClient:
    def __init__(self, base_url: str = "http://localhost:8000"):
        self._base_url = base_url
        self._client = httpx.AsyncClient(base_url=base_url, timeout=5.0)

    async def send(self, entry: LogEntry) -> bool:
        try:
            resp = await self._client.post("/api/logs", json=entry.model_dump())
            return resp.status_code == 200
        except Exception as e:
            logger.warning(f"Failed to send log: {e}")
            return False

    async def send_batch(self, entries: list[LogEntry]) -> bool:
        try:
            resp = await self._client.post(
                "/api/logs/batch", json=[e.model_dump() for e in entries]
            )
            return resp.status_code == 200
        except Exception as e:
            logger.warning(f"Failed to send batch: {e}")
            return False

    async def close(self):
        await self._client.aclose()
