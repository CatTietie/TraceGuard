from __future__ import annotations

import httpx
from fastapi import FastAPI

from traceguard_common.trace_context import TracingMiddleware, get_trace_context, inject_headers

app = FastAPI()
app.add_middleware(TracingMiddleware, service_name="order-service")


@app.get("/api/health")
async def health():
    return {"status": "ok"}


@app.post("/api/orders")
async def create_order(user_id: str = "1", amount: float = 100.0):
    ctx = get_trace_context()
    headers = inject_headers(ctx) if ctx else {}

    async with httpx.AsyncClient() as client:
        user_resp = await client.get(f"http://localhost:8001/api/users/{user_id}", headers=headers)
        payment_resp = await client.post(
            "http://localhost:8002/api/payments",
            json={"user_id": user_id, "amount": amount},
            headers=headers,
        )

    return {
        "order_id": "order-001",
        "user": user_resp.json(),
        "payment": payment_resp.json(),
    }
