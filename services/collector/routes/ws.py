from __future__ import annotations

import asyncio
import json
import logging

from fastapi import APIRouter, WebSocket, WebSocketDisconnect

from ..alert_engine import subscribe, unsubscribe

logger = logging.getLogger(__name__)

router = APIRouter()


@router.websocket("/ws/alerts")
async def ws_alerts(websocket: WebSocket):
    await websocket.accept()
    queue = subscribe()
    send_task: asyncio.Task | None = None

    async def _sender():
        try:
            while True:
                event = await queue.get()
                await websocket.send_json(event)
        except WebSocketDisconnect:
            pass
        except asyncio.CancelledError:
            pass
        except Exception as e:
            logger.error(f"WebSocket send error: {e}", exc_info=True)

    send_task = asyncio.create_task(_sender())

    try:
        while True:
            raw = await websocket.receive_text()
            try:
                message = json.loads(raw)
                await _handle_client_message(websocket, message)
            except json.JSONDecodeError as e:
                logger.error(
                    f"WebSocket received malformed JSON from client: {e}, raw={raw!r:.200}",
                    exc_info=True,
                )
                await websocket.send_json({"error": "invalid JSON", "detail": str(e)})
            except Exception as e:
                logger.error(
                    f"WebSocket message processing failed: {e}, message={raw!r:.200}",
                    exc_info=True,
                )
                await websocket.send_json({"error": "processing_failed", "detail": str(e)})
    except WebSocketDisconnect:
        logger.info("WebSocket client disconnected")
    except Exception as e:
        logger.error(f"WebSocket connection error: {e}", exc_info=True)
    finally:
        if send_task:
            send_task.cancel()
            try:
                await send_task
            except asyncio.CancelledError:
                pass
        unsubscribe(queue)


async def _handle_client_message(websocket: WebSocket, message: dict) -> None:
    msg_type = message.get("type")
    if msg_type == "ping":
        await websocket.send_json({"type": "pong"})
    elif msg_type == "subscribe_service":
        await websocket.send_json({"type": "ack", "subscribed": message.get("service")})
    else:
        await websocket.send_json({"type": "unknown_command", "received": msg_type})
