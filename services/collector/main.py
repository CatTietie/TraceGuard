from __future__ import annotations

import logging
import os
from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from .db import init_db, close_db
from .batch_writer import start_writer, stop_writer, flush_all
from .alert_engine import start_alert_engine, stop_alert_engine
from .sampling import start_sampling, stop_sampling
from .routes.ingest import router as ingest_router
from .routes.query import router as query_router
from .routes.audit import router as audit_router
from .routes.alerts import router as alerts_router
from .routes.ws import router as ws_router

logger = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(app: FastAPI):
    await init_db()
    await start_writer()
    await start_sampling()
    await start_alert_engine()
    logger.info("Collector started")
    yield
    await stop_alert_engine()
    await stop_sampling()
    await stop_writer()
    await close_db()


app = FastAPI(lifespan=lifespan)
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])
app.include_router(ingest_router)
app.include_router(query_router)
app.include_router(audit_router)
app.include_router(alerts_router)
app.include_router(ws_router)


@app.get("/api/health")
async def health():
    return {"status": "ok"}


@app.post("/api/debug/flush")
async def debug_flush():
    await flush_all()
    return {"status": "flushed"}
