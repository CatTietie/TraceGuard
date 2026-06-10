from __future__ import annotations

import asyncio
import os
import sys

import pytest
import pytest_asyncio

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "services", "collector"))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "shared"))

os.environ["DB_PATH"] = "test_traceguard.db"


@pytest.fixture(scope="session")
def event_loop():
    loop = asyncio.new_event_loop()
    yield loop
    loop.close()


@pytest_asyncio.fixture(scope="session")
async def collector_app():
    if os.path.exists("test_traceguard.db"):
        os.remove("test_traceguard.db")

    from services.collector.db import init_db, close_db
    from services.collector.batch_writer import start_writer, stop_writer
    from services.collector.main import app

    await init_db()
    await start_writer()
    yield app
    await stop_writer()
    await close_db()
