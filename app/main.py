from __future__ import annotations

import asyncio
import json
import os
import time
from collections import defaultdict, deque
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import Any, Deque
from uuid import uuid4

import jwt
from aio_pika import ExchangeType, Message, connect_robust
from fastapi import FastAPI, WebSocket, WebSocketDisconnect


PORT = int(os.getenv("PORT", "3000"))
JWT_SECRET = os.getenv("JWT_SECRET", "dev-secret")
RABBITMQ_URL = os.getenv("RABBITMQ_URL")
LOG_PATH = os.getenv("CHAT_LOG_PATH", "chat_messages.jsonl")


@dataclass
class ChatMessage:
    id: str
    room_id: str
    user_id: str
    text: str
    ts: float


rooms: dict[str, set[WebSocket]] = defaultdict(set)
history: dict[str, Deque[ChatMessage]] = defaultdict(lambda: deque(maxlen=500))


def _verify_token(token: str) -> str:
    try:
        claims = jwt.decode(token, JWT_SECRET, algorithms=["HS256"])
    except jwt.PyJWTError:
        raise ValueError("BAD_TOKEN")
    sub = claims.get("sub")
    if not sub:
        raise ValueError("BAD_TOKEN")
    return str(sub)


def _append_log(msg: ChatMessage) -> None:
    with open(LOG_PATH, "a", encoding="utf-8") as f:
        f.write(json.dumps(msg.__dict__, separators=(",", ":")) + "\n")


async def _rabbitmq_publish(room_id: str, msg: ChatMessage) -> None:
    if not RABBITMQ_URL:
        return
    conn = await connect_robust(RABBITMQ_URL)
    try:
        ch = await conn.channel()
        ex = await ch.declare_exchange("chat", ExchangeType.FANOUT, durable=True)
        await ex.publish(Message(body=json.dumps({"roomId": room_id, "message": msg.__dict__}).encode("utf-8")), routing_key="")
    finally:
        await conn.close()


async def _rabbitmq_consume(app: FastAPI) -> None:
    if not RABBITMQ_URL:
        return
    conn = await connect_robust(RABBITMQ_URL)
    ch = await conn.channel()
    ex = await ch.declare_exchange("chat", ExchangeType.FANOUT, durable=True)
    q = await ch.declare_queue(exclusive=True)
    await q.bind(ex)

    async with q.iterator() as it:
        async for msg in it:
            async with msg.process(requeue=False):
                data = json.loads(msg.body.decode("utf-8"))
                room_id = data["roomId"]
                m = data["message"]
                cm = ChatMessage(**m)
                # deliver to locally connected clients too
                await _broadcast(room_id, {"type": "message", "message": cm.__dict__})


async def _broadcast(room_id: str, payload: dict[str, Any]) -> None:
    conns = list(rooms.get(room_id, set()))
    if not conns:
        return
    msg = json.dumps(payload)
    await asyncio.gather(*[ws.send_text(msg) for ws in conns], return_exceptions=True)


@asynccontextmanager
async def lifespan(app: FastAPI):
    task: asyncio.Task[None] | None = None
    if RABBITMQ_URL:
        task = asyncio.create_task(_rabbitmq_consume(app))
    yield
    if task:
        task.cancel()


app = FastAPI(title="samp-py-realtime-chat-rabbitmq", lifespan=lifespan)


@app.get("/health")
def healthz():
    return {"ok": True, "rabbitmq": bool(RABBITMQ_URL)}


@app.websocket("/ws")
async def ws_endpoint(ws: WebSocket):
    token = ws.query_params.get("token")
    if not token:
        auth = ws.headers.get("authorization")
        if auth and auth.lower().startswith("bearer "):
            token = auth.split(" ", 1)[1].strip()
    await ws.accept()
    try:
        if not token:
            await ws.send_text(json.dumps({"type": "error", "code": "UNAUTHORIZED", "message": "Missing token"}))
            await ws.close(code=4401)
            return
        try:
            user_id = _verify_token(token)
        except ValueError:
            await ws.send_text(json.dumps({"type": "error", "code": "UNAUTHORIZED", "message": "Bad token"}))
            await ws.close(code=4401)
            return

        joined: set[str] = set()

        while True:
            raw = await ws.receive_text()
            try:
                msg = json.loads(raw)
            except Exception:
                await ws.send_text(json.dumps({"type": "error", "code": "BAD_REQUEST", "message": "Invalid JSON"}))
                continue

            t = msg.get("type")
            room_id = msg.get("roomId")
            if t == "join" and room_id:
                rooms[room_id].add(ws)
                joined.add(room_id)
                await ws.send_text(json.dumps({"type": "joined", "roomId": room_id}))
                continue

            if t == "history" and room_id:
                limit = int(msg.get("limit", 20))
                items = list(history[room_id])[-max(1, min(200, limit)) :]
                await ws.send_text(json.dumps({"type": "history", "roomId": room_id, "messages": [m.__dict__ for m in items]}))
                continue

            if t == "message" and room_id and isinstance(msg.get("text"), str):
                cm = ChatMessage(
                    id=f"msg_{uuid4().hex[:10]}",
                    room_id=room_id,
                    user_id=user_id,
                    text=msg["text"],
                    ts=time.time(),
                )
                history[room_id].append(cm)
                _append_log(cm)
                await _broadcast(room_id, {"type": "message", "message": cm.__dict__})
                # publish for other instances
                await _rabbitmq_publish(room_id, cm)
                await ws.send_text(json.dumps({"type": "message_delivered", "roomId": room_id, "messageId": cm.id}))
                continue

            await ws.send_text(json.dumps({"type": "error", "code": "BAD_REQUEST", "message": "Unknown message"}))
    except WebSocketDisconnect:
        pass
    finally:
        # cleanup
        for rid in list(rooms.keys()):
            rooms[rid].discard(ws)


if __name__ == "__main__":
    import uvicorn

    uvicorn.run("app.main:app", host="0.0.0.0", port=PORT, reload=False)

