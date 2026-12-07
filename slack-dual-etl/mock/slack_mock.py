"""Synthetic Slack Web API + WebSocket Events mock server for BE-3 dual-mode testing."""

import asyncio
import os
import threading
import time
import uuid
from typing import Any, Dict, List, Optional, Set

from fastapi import FastAPI, HTTPException, Query, WebSocket, WebSocketDisconnect
from pydantic import BaseModel

app = FastAPI(title="Slack Web API + Socket Mock Server", version="1.0.0")

_LOCK = threading.Lock()
_CONNECTED_WS: Set[WebSocket] = set()
_MAIN_LOOP: Optional[asyncio.AbstractEventLoop] = None

MOCK_CHANNELS = [
    {"id": "C1234", "name": "wealth-advisory", "is_private": False, "topic": {"value": "Client mandates"}, "purpose": {"value": "Advisory compliance"}, "num_members": 18},
    {"id": "C2345", "name": "sec-17a4-audit", "is_private": True, "topic": {"value": "Audit trail"}, "purpose": {"value": "SEC 17a-4 surveillance"}, "num_members": 9},
    {"id": "C3456", "name": "deal-desk", "is_private": False, "topic": {"value": "Institutional deals"}, "purpose": {"value": "Deal approvals"}, "num_members": 24},
    {"id": "C4567", "name": "trading-ops", "is_private": True, "topic": {"value": "Trade confirmations"}, "purpose": {"value": "Execution desk"}, "num_members": 14},
]

MOCK_USERS = [
    {"id": "U001", "name": "a.mercer", "real_name": "Alice Mercer", "is_bot": False, "profile": {"email": "alice@glynac.ai", "title": "Compliance Officer"}},
    {"id": "U002", "name": "b.chen", "real_name": "Bob Chen", "is_bot": False, "profile": {"email": "bob@glynac.ai", "title": "Portfolio Manager"}},
    {"id": "U003", "name": "c.patel", "real_name": "Cara Patel", "is_bot": False, "profile": {"email": "cara@glynac.ai", "title": "Deal Desk Lead"}},
    {"id": "U004", "name": "d.silva", "real_name": "Diego Silva", "is_bot": False, "profile": {"email": "diego@glynac.ai", "title": "Risk Analyst"}},
]


def _seed_messages(msgs_per_channel: int = 50) -> tuple[Dict[str, List[Dict[str, Any]]], Dict[str, List[Dict[str, Any]]]]:
    history: Dict[str, List[Dict[str, Any]]] = {}
    replies: Dict[str, List[Dict[str, Any]]] = {}
    base_ts = 1740000000
    for idx, ch in enumerate(MOCK_CHANNELS):
        cid = ch["id"]
        items: List[Dict[str, Any]] = []
        for i in range(1, msgs_per_channel + 1):
            ts_val = f"{base_ts + idx * 10000 + i * 15}.{i:06d}"
            uid = MOCK_USERS[(i + idx) % len(MOCK_USERS)]["id"]
            msg: Dict[str, Any] = {
                "type": "message",
                "ts": ts_val,
                "user": uid,
                "text": f"[{ch['name']}] Compliance log message #{i} for client review",
            }
            if i % 10 == 0:
                msg["reply_count"] = 2
                msg["thread_ts"] = ts_val
                replies[f"{cid}:{ts_val}"] = [
                    msg,
                    {"type": "message", "ts": f"{base_ts + idx * 10000 + i * 15 + 1}.000001", "thread_ts": ts_val, "user": "U001", "text": f"Compliance approved thread #{i}"},
                    {"type": "message", "ts": f"{base_ts + idx * 10000 + i * 15 + 2}.000002", "thread_ts": ts_val, "user": "U002", "text": f"Archived confirmation #{i}"},
                ]
            if i % 12 == 0:
                msg["files"] = [{
                    "id": f"F{cid}{i:04d}",
                    "name": f"disclosure_{cid}_{i}.pdf",
                    "mimetype": "application/pdf",
                    "size": 4096 + i * 100,
                }]
            if i % 8 == 0:
                msg["reactions"] = [{"name": "white_check_mark", "users": ["U001"]}]
            items.append(msg)
        # Slack conversations.history returns newest-first by default; ascending or descending both supported
        history[cid] = list(reversed(items))
    return history, replies


_HISTORY, _REPLIES = _seed_messages(int(os.getenv("MOCK_MESSAGES_PER_CHANNEL", "50")))


@app.on_event("startup")
async def _capture_loop():
    global _MAIN_LOOP
    _MAIN_LOOP = asyncio.get_running_loop()


class EmitMessageRequest(BaseModel):
    channel: str = "C1234"
    user: str = "U001"
    text: str = "Live compliance alert: client trade executed"
    reaction: Optional[str] = None
    filename: Optional[str] = None


@app.get("/health")
def health() -> Dict[str, Any]:
    return {
        "status": "healthy",
        "service": "slack_mock",
        "channels": len(MOCK_CHANNELS),
        "ws_clients": len(_CONNECTED_WS),
    }


@app.get("/api/conversations.list")
def conversations_list(cursor: Optional[str] = Query(default=None), limit: int = Query(default=100)) -> Dict[str, Any]:
    start = int(cursor) if cursor else 0
    chunk = MOCK_CHANNELS[start:start + limit]
    nxt = str(start + limit) if start + limit < len(MOCK_CHANNELS) else ""
    return {"ok": True, "channels": chunk, "response_metadata": {"next_cursor": nxt}}


@app.get("/api/users.list")
def users_list(cursor: Optional[str] = Query(default=None), limit: int = Query(default=100)) -> Dict[str, Any]:
    start = int(cursor) if cursor else 0
    chunk = MOCK_USERS[start:start + limit]
    nxt = str(start + limit) if start + limit < len(MOCK_USERS) else ""
    return {"ok": True, "members": chunk, "response_metadata": {"next_cursor": nxt}}


@app.get("/api/conversations.history")
def conversations_history(
    channel: str = Query(...),
    cursor: Optional[str] = Query(default=None),
    oldest: Optional[str] = Query(default=None),
    limit: int = Query(default=25),
) -> Dict[str, Any]:
    with _LOCK:
        msgs = list(_HISTORY.get(channel, []))
    if oldest:
        oldest_f = float(oldest)
        msgs = [m for m in msgs if float(m["ts"]) > oldest_f]
    start = int(cursor) if cursor else 0
    chunk = msgs[start:start + limit]
    nxt = str(start + limit) if start + limit < len(msgs) else ""
    return {"ok": True, "messages": chunk, "has_more": bool(nxt), "response_metadata": {"next_cursor": nxt}}


@app.get("/api/conversations.replies")
def conversations_replies(
    channel: str = Query(...),
    ts: str = Query(...),
    cursor: Optional[str] = Query(default=None),
    limit: int = Query(default=100),
) -> Dict[str, Any]:
    key = f"{channel}:{ts}"
    items = _REPLIES.get(key, [])
    start = int(cursor) if cursor else 0
    chunk = items[start:start + limit]
    nxt = str(start + limit) if start + limit < len(items) else ""
    return {"ok": True, "messages": chunk, "has_more": bool(nxt), "response_metadata": {"next_cursor": nxt}}


@app.post("/mock/emit")
async def emit_live_event(req: EmitMessageRequest) -> Dict[str, Any]:
    ts = f"{time.time():.6f}"
    event: Dict[str, Any] = {
        "type": "message",
        "channel": req.channel,
        "user": req.user,
        "text": req.text,
        "ts": ts,
    }
    if req.reaction:
        event["reactions"] = [{"name": req.reaction, "users": [req.user]}]
    if req.filename:
        event["files"] = [{
            "id": f"FRT{uuid.uuid4().hex[:6].upper()}",
            "name": req.filename,
            "mimetype": "application/pdf",
            "size": 2048,
        }]
    with _LOCK:
        _HISTORY.setdefault(req.channel, []).insert(0, event)

    dead: List[WebSocket] = []
    for ws in list(_CONNECTED_WS):
        try:
            await ws.send_json({"type": "event_callback", "event": event})
        except Exception:
            dead.append(ws)
    for ws in dead:
        _CONNECTED_WS.discard(ws)
    return {"ok": True, "ts": ts, "broadcast_clients": len(_CONNECTED_WS), "event": event}


@app.websocket("/ws")
async def websocket_stream(ws: WebSocket):
    await ws.accept()
    _CONNECTED_WS.add(ws)
    try:
        while True:
            # Keep connection open; client can send pings or wait for /mock/emit broadcasts
            await ws.receive_text()
    except WebSocketDisconnect:
        _CONNECTED_WS.discard(ws)
    except Exception:
        _CONNECTED_WS.discard(ws)
