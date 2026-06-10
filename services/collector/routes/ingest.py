from __future__ import annotations

from fastapi import APIRouter, HTTPException

from traceguard_common.schemas import LogEntry

from ..batch_writer import enqueue
from ..sampling import should_accept

router = APIRouter()


@router.post("/api/logs")
async def ingest_log(entry: LogEntry):
    accepted, entry_to_enqueue = should_accept(entry)
    if not accepted:
        return {"status": "sampled"}
    if not await enqueue(entry_to_enqueue):
        raise HTTPException(status_code=503, detail="Log queue full")
    return {"status": "accepted"}


@router.post("/api/logs/batch")
async def ingest_batch(entries: list[LogEntry]):
    dropped = 0
    for entry in entries:
        accepted, entry_to_enqueue = should_accept(entry)
        if not accepted:
            continue
        if not await enqueue(entry_to_enqueue):
            dropped += 1
    if dropped > 0:
        raise HTTPException(
            status_code=503,
            detail=f"{dropped}/{len(entries)} entries dropped",
        )
    return {"status": "accepted", "count": len(entries)}
