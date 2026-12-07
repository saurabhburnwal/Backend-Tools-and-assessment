"""FastAPI server & Web Monitoring Console for Slack Dual-Mode Ingestion Engine (BE-3)."""

import logging
from pathlib import Path
from typing import Any, Dict, Optional

import httpx
from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.responses import FileResponse, JSONResponse
from pydantic import BaseModel

from config import get_settings
from services.clickhouse_service import SlackClickHouseService
from services.historical_engine import HistoricalBackfillEngine
from services.minio_service import SlackMinIOService
from services.realtime_engine import RealtimeStreamingEngine
from services.state_store import SlackStateStore

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)

settings = get_settings()
store = SlackStateStore(settings.state_db_path)
minio = SlackMinIOService(
    settings.minio_endpoint, settings.minio_access_key, settings.minio_secret_key, settings.minio_bucket
)
clickhouse = SlackClickHouseService(
    settings.clickhouse_host,
    settings.clickhouse_port,
    settings.clickhouse_user,
    settings.clickhouse_password,
    settings.clickhouse_database,
    settings.minio_endpoint,
    settings.minio_access_key,
    settings.minio_secret_key,
    settings.minio_bucket,
)
historical = HistoricalBackfillEngine(settings, store, minio, clickhouse)
realtime = RealtimeStreamingEngine(settings, store, minio, clickhouse)

app = FastAPI(title=settings.app_title, version="1.0.0")


@app.middleware("http")
async def apply_forwarded_prefix(request: Request, call_next):
    prefix = request.headers.get("x-forwarded-prefix", "").rstrip("/")
    if prefix:
        request.scope["root_path"] = prefix
    return await call_next(request)
STATIC_DIR = Path(__file__).resolve().parent / "static"


class StartHistoricalRequest(BaseModel):
    reset: bool = False


class EmitSlackMessageRequest(BaseModel):
    channel: str = "C1234"
    user: str = "U001"
    text: str = "Live compliance alert: client trade executed"
    reaction: Optional[str] = "white_check_mark"
    filename: Optional[str] = None


class SqlRequest(BaseModel):
    sql: str


@app.get("/")
def console_ui():
    idx = STATIC_DIR / "index.html"
    if idx.exists():
        return FileResponse(str(idx))
    return {"service": settings.app_title, "docs": "/docs"}


@app.get("/health")
def health() -> JSONResponse:
    ch = clickhouse.health_check()
    try:
        minio.ensure_bucket()
        minio_ok = True
        minio_err = None
    except Exception as exc:
        minio_ok = False
        minio_err = str(exc)
    ok = ch.get("healthy") and minio_ok
    return JSONResponse(
        content={
            "status": "healthy" if ok else "degraded",
            "service": "slack-dual-etl",
            "checks": {
                "clickhouse": ch,
                "minio": {"healthy": minio_ok, "bucket": settings.minio_bucket, "error": minio_err},
            },
            "modes": {
                "historical": store.get_mode_status("historical").get("status"),
                "realtime": store.get_mode_status("realtime").get("status"),
            },
        },
        status_code=200 if ok else 503,
    )


@app.get("/api/status")
def full_status() -> Dict[str, Any]:
    counts: Dict[str, int] = {}
    try:
        counts = clickhouse.get_counts()
    except Exception:
        pass
    return {
        "historical": store.get_mode_status("historical"),
        "realtime": store.get_mode_status("realtime"),
        "counts": counts,
        "logs": store.get_logs(limit=150),
    }


@app.post("/api/historical/start", status_code=202)
def start_historical(req: Optional[StartHistoricalRequest] = None) -> Dict[str, Any]:
    reset = req.reset if req else False
    return {"success": True, "mode": historical.start(reset=reset)}


@app.post("/api/historical/pause")
def pause_historical() -> Dict[str, Any]:
    return {"success": True, "mode": historical.pause()}


@app.post("/api/historical/resume", status_code=202)
def resume_historical() -> Dict[str, Any]:
    return {"success": True, "mode": historical.resume()}


@app.post("/api/realtime/start")
def start_realtime() -> Dict[str, Any]:
    return {"success": True, "mode": realtime.start()}


@app.post("/api/realtime/pause")
def pause_realtime() -> Dict[str, Any]:
    return {"success": True, "mode": realtime.pause()}


@app.post("/api/realtime/resume")
def resume_realtime() -> Dict[str, Any]:
    return {"success": True, "mode": realtime.resume()}


@app.post("/api/slack/events")
def slack_events_webhook(payload: Dict[str, Any]) -> Dict[str, Any]:
    if payload.get("type") == "url_verification":
        return {"challenge": payload.get("challenge")}
    event = payload.get("event") or payload
    accepted = realtime.ingest_event(event)
    if accepted:
        realtime.flush_now()
    return {"ok": True, "accepted": accepted}


@app.post("/api/mock/send")
def send_mock_live_message(req: EmitSlackMessageRequest) -> Dict[str, Any]:
    mock_base = settings.slack_api_base_url.removesuffix("/api").rstrip("/")
    try:
        with httpx.Client(timeout=5.0) as client:
            r = client.post(f"{mock_base}/mock/emit", json=req.model_dump())
            r.raise_for_status()
            return r.json()
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"Slack mock unreachable: {exc}")


@app.get("/api/clickhouse/timeline")
def get_timeline(
    channel_id: str = Query(default=""),
    search: str = Query(default=""),
    limit: int = Query(default=50, ge=1, le=200),
) -> Dict[str, Any]:
    try:
        rows = clickhouse.query_timeline(channel_id=channel_id, search=search, limit=limit)
        return {"rows": rows, "count": len(rows)}
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc))


@app.post("/api/clickhouse/query")
def run_ch_sql(req: SqlRequest) -> Dict[str, Any]:
    try:
        return clickhouse.run_select(req.sql)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc))


@app.get("/api/minio/files")
def minio_files(prefix: str = Query(default="slack/")) -> Dict[str, Any]:
    try:
        return {"bucket": settings.minio_bucket, "prefix": prefix, "files": minio.list_files(prefix=prefix)}
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc))


@app.get("/api/minio/preview")
def minio_preview(key: str = Query(...)) -> Dict[str, Any]:
    try:
        return minio.preview_file(key)
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc))
