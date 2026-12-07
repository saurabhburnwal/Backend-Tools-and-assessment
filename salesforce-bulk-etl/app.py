"""FastAPI server and Web Monitoring Console for Salesforce Bulk API v2 Ingestion."""

import logging
import os
from pathlib import Path
from typing import Any, Dict, List, Optional

import httpx
from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel

from config import get_settings
from services.clickhouse_service import ClickHouseService
from services.ingestion_manager import SalesforceIngestionManager
from services.minio_service import MinIOService
from services.object_schemas import DEFAULT_OBJECT_LIST
from services.state_store import StateStore

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)

settings = get_settings()
store = StateStore(settings.state_db_path)
minio = MinIOService(
    endpoint_url=settings.minio_endpoint,
    access_key=settings.minio_access_key,
    secret_key=settings.minio_secret_key,
    bucket=settings.minio_bucket,
)
clickhouse = ClickHouseService(
    host=settings.clickhouse_host,
    port=settings.clickhouse_port,
    username=settings.clickhouse_user,
    password=settings.clickhouse_password,
    database=settings.clickhouse_database,
    minio_endpoint=settings.minio_endpoint,
    minio_access_key=settings.minio_access_key,
    minio_secret_key=settings.minio_secret_key,
    minio_bucket=settings.minio_bucket,
)
manager = SalesforceIngestionManager(settings, store, minio, clickhouse)

app = FastAPI(title=settings.app_title, version="1.0.0")


@app.middleware("http")
async def apply_forwarded_prefix(request: Request, call_next):
    prefix = request.headers.get("x-forwarded-prefix", "").rstrip("/")
    if prefix:
        request.scope["root_path"] = prefix
    return await call_next(request)
STATIC_DIR = Path(__file__).resolve().parent / "static"
if STATIC_DIR.exists():
    app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")


class TriggerSyncRequest(BaseModel):
    org_id: Optional[str] = None
    objects: Optional[List[str]] = None


class ClickHouseQueryRequest(BaseModel):
    sql: str


class RateLimitSimulationRequest(BaseModel):
    rate_limit_every: int = 0
    records_per_object: Optional[int] = None


@app.get("/")
def console_ui():
    index_file = STATIC_DIR / "index.html"
    if index_file.exists():
        return FileResponse(str(index_file))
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
    payload = {
        "status": "healthy" if ok else "degraded",
        "service": "salesforce-bulk-etl",
        "checks": {
            "clickhouse": ch,
            "minio": {"healthy": minio_ok, "bucket": settings.minio_bucket, "error": minio_err},
            "objects_supported": len(DEFAULT_OBJECT_LIST),
        },
    }
    return JSONResponse(content=payload, status_code=200 if ok else 503)


@app.get("/api/objects")
def list_supported_objects() -> Dict[str, Any]:
    return {"objects": DEFAULT_OBJECT_LIST, "count": len(DEFAULT_OBJECT_LIST)}


@app.post("/api/jobs/trigger", status_code=202)
def trigger_sync(req: TriggerSyncRequest) -> Dict[str, Any]:
    try:
        job = manager.start_sync(org_id=req.org_id, objects=req.objects)
        return {"success": True, "job": job}
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))


@app.get("/api/jobs")
def list_jobs(limit: int = Query(default=50, ge=1, le=200)) -> Dict[str, Any]:
    return {"jobs": store.list_jobs(limit=limit)}


@app.get("/api/jobs/{job_id}")
def get_job(job_id: str) -> Dict[str, Any]:
    job = store.get_job(job_id)
    if not job:
        raise HTTPException(status_code=404, detail="Job not found")
    return {"job": job, "logs": store.get_logs(job_id)}


@app.post("/api/jobs/{job_id}/pause")
def pause_job(job_id: str) -> Dict[str, Any]:
    try:
        return {"success": True, "job": manager.pause_job(job_id)}
    except KeyError as exc:
        raise HTTPException(status_code=404, detail=str(exc))
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))


@app.post("/api/jobs/{job_id}/resume", status_code=202)
def resume_job(job_id: str) -> Dict[str, Any]:
    try:
        return {"success": True, "job": manager.resume_job(job_id)}
    except KeyError as exc:
        raise HTTPException(status_code=404, detail=str(exc))
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))


@app.get("/api/jobs/{job_id}/logs")
def get_job_logs(job_id: str, limit: int = Query(default=200, ge=1, le=1000)) -> Dict[str, Any]:
    return {"job_id": job_id, "logs": store.get_logs(job_id, limit=limit)}


@app.get("/api/clickhouse/tables")
def ch_tables() -> Dict[str, Any]:
    try:
        return {"database": settings.clickhouse_database, "tables": clickhouse.list_tables()}
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc))


@app.get("/api/clickhouse/tables/{table_name}")
def ch_inspect_table(table_name: str, limit: int = Query(default=50, ge=1, le=200)) -> Dict[str, Any]:
    try:
        return clickhouse.inspect_table(table_name, limit=limit)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc))


@app.post("/api/clickhouse/query")
def ch_query(req: ClickHouseQueryRequest) -> Dict[str, Any]:
    try:
        return clickhouse.run_select_query(req.sql)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc))


@app.get("/api/minio/browse")
def minio_browse(prefix: str = Query(default="salesforce/")) -> Dict[str, Any]:
    try:
        files = minio.list_files(prefix=prefix)
        return {"bucket": settings.minio_bucket, "prefix": prefix, "files": files}
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc))


@app.get("/api/minio/preview")
def minio_preview(key: str = Query(...)) -> Dict[str, Any]:
    try:
        return minio.preview_file(key)
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc))


@app.get("/api/mock/config")
def get_mock_config() -> Dict[str, Any]:
    try:
        with httpx.Client(timeout=5.0) as client:
            r = client.get(f"{settings.sf_instance_url.rstrip('/')}/health")
            r.raise_for_status()
            return r.json()
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"Mock server unreachable: {exc}")


@app.post("/api/mock/config")
def configure_mock(req: RateLimitSimulationRequest) -> Dict[str, Any]:
    try:
        with httpx.Client(timeout=5.0) as client:
            r = client.post(
                f"{settings.sf_instance_url.rstrip('/')}/mock/config",
                json={
                    "rate_limit_every": req.rate_limit_every,
                    "records_per_object": req.records_per_object,
                },
            )
            r.raise_for_status()
            return r.json()
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"Mock server unreachable: {exc}")
