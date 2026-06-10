from __future__ import annotations

from fastapi import FastAPI

from traceguard_common.trace_context import TracingMiddleware

app = FastAPI()
app.add_middleware(TracingMiddleware, service_name="user-service")

MOCK_USERS = {
    "1": {"id": "1", "name": "Alice", "email": "alice@example.com"},
    "2": {"id": "2", "name": "Bob", "email": "bob@example.com"},
}


@app.get("/api/health")
async def health():
    return {"status": "ok"}


@app.get("/api/users/{user_id}")
async def get_user(user_id: str):
    user = MOCK_USERS.get(user_id)
    if not user:
        return {"error": "not found"}, 404
    return user
