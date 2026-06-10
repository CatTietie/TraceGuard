from __future__ import annotations

import random

from fastapi import FastAPI

from traceguard_common.trace_context import TracingMiddleware

app = FastAPI()
app.add_middleware(TracingMiddleware, service_name="payment-service")


@app.get("/api/health")
async def health():
    return {"status": "ok"}


@app.post("/api/payments")
async def process_payment(payload: dict = {}):
    amount = payload.get("amount", 0)
    if random.random() < 0.1:
        return {"status": "failed", "reason": "insufficient_funds"}
    return {"status": "success", "transaction_id": f"txn-{random.randint(1000, 9999)}"}
