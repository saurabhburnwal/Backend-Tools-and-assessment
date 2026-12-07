"""Synthetic Salesforce Bulk API v2 & OAuth2 mock server serving 10 CRM objects."""

import csv
import io
import os
import random
import threading
import time
import uuid
from datetime import date, datetime, timedelta, timezone
from typing import Any, Dict, List, Optional

from fastapi import FastAPI, Header, HTTPException, Query, Request, Response
from fastapi.responses import PlainTextResponse
from pydantic import BaseModel

app = FastAPI(title="Salesforce Bulk API v2 Mock Server", version="59.0")

# Runtime fault-injection & dataset configuration
MOCK_STATE: Dict[str, Any] = {
    "records_per_object": int(os.getenv("MOCK_RECORDS_PER_OBJECT", "120")),
    "rate_limit_every": int(os.getenv("MOCK_RATE_LIMIT_EVERY", "0")),
    "poll_delay_calls": int(os.getenv("MOCK_POLL_DELAY_CALLS", "1")),
    "request_counter": 0,
}
_LOCK = threading.Lock()
_JOBS: Dict[str, Dict[str, Any]] = {}
_INGEST_JOBS: Dict[str, Dict[str, Any]] = {}


def _generate_rows(object_name: str, count: int) -> List[Dict[str, Any]]:
    rng = random.Random(f"sf-{object_name}")
    base_dt = datetime(2026, 10, 1, 9, 0, tzinfo=timezone.utc)
    rows: List[Dict[str, Any]] = []
    stages = ["Prospecting", "Qualification", "Proposal/Price Quote", "Negotiation/Review", "Closed Won", "Closed Lost"]
    industries = ["Wealth Management", "FinTech", "Asset Management", "Banking", "Insurance"]
    priorities = ["Low", "Medium", "High"]

    for i in range(1, count + 1):
        created = base_dt + timedelta(hours=i * 3)
        modified = created + timedelta(hours=rng.randint(1, 72))
        acc_id = f"001XX00000{((i - 1) % max(1, count // 2)) + 1:05d}"
        prod_id = f"01tXX00000{((i - 1) % 20) + 1:05d}"
        con_id = f"003XX00000{i:05d}"
        c_iso = created.strftime("%Y-%m-%dT%H:%M:%S.000Z")
        m_iso = modified.strftime("%Y-%m-%dT%H:%M:%S.000Z")

        if object_name == "Account":
            rows.append({
                "Id": f"001XX00000{i:05d}",
                "Name": f"Apex Wealth Client {i:03d}",
                "Type": rng.choice(["Customer - Direct", "Prospect", "Partner"]),
                "Industry": rng.choice(industries),
                "AnnualRevenue": round(rng.uniform(250000, 50000000), 2),
                "NumberOfEmployees": rng.randint(10, 5000),
                "BillingCountry": rng.choice(["USA", "UK", "Canada", "Singapore"]),
                "Rating": rng.choice(["Hot", "Warm", "Cold"]),
                "CreatedDate": c_iso,
                "LastModifiedDate": m_iso,
            })
        elif object_name == "Contact":
            rows.append({
                "Id": con_id,
                "AccountId": acc_id,
                "FirstName": f"Alex{i}",
                "LastName": f"Morgan{i}",
                "Email": f"alex.morgan{i}@client{i}.example.com",
                "Title": rng.choice(["Managing Director", "VP Finance", "Portfolio Manager", "CIO"]),
                "Department": rng.choice(["Wealth", "Treasury", "Operations"]),
                "LeadSource": rng.choice(["Web", "Referral", "Partner"]),
                "CreatedDate": c_iso,
                "LastModifiedDate": m_iso,
            })
        elif object_name == "Opportunity":
            stage = rng.choice(stages)
            is_closed = stage in ("Closed Won", "Closed Lost")
            is_won = stage == "Closed Won"
            prob = 100.0 if is_won else (0.0 if is_closed else rng.choice([20.0, 40.0, 65.0, 80.0]))
            rows.append({
                "Id": f"006XX00000{i:05d}",
                "AccountId": acc_id,
                "Name": f"Advisory Mandate {i:03d}",
                "StageName": stage,
                "Amount": round(rng.uniform(15000, 750000), 2),
                "Probability": prob,
                "CloseDate": (date(2026, 11, 1) + timedelta(days=i)).isoformat(),
                "IsClosed": str(is_closed).lower(),
                "IsWon": str(is_won).lower(),
                "Type": rng.choice(["New Business", "Existing Business"]),
                "CreatedDate": c_iso,
                "LastModifiedDate": m_iso,
            })
        elif object_name == "Lead":
            converted = i % 4 == 0
            rows.append({
                "Id": f"00QXX00000{i:05d}",
                "FirstName": f"Jordan{i}",
                "LastName": f"Lee{i}",
                "Company": f"Horizon Capital {i:03d}",
                "Email": f"jordan.lee{i}@horizon{i}.example.com",
                "Status": "Qualified" if converted else rng.choice(["Open - Not Contacted", "Working - Contacted"]),
                "LeadSource": rng.choice(["Web", "Event", "Partner"]),
                "AnnualRevenue": round(rng.uniform(100000, 10000000), 2),
                "IsConverted": str(converted).lower(),
                "CreatedDate": c_iso,
                "LastModifiedDate": m_iso,
            })
        elif object_name == "Task":
            closed = i % 2 == 0
            rows.append({
                "Id": f"00TXX00000{i:05d}",
                "WhoId": con_id,
                "WhatId": acc_id,
                "Subject": f"Quarterly portfolio review #{i}",
                "Status": "Completed" if closed else "In Progress",
                "Priority": rng.choice(priorities),
                "ActivityDate": (date(2026, 11, 5) + timedelta(days=i % 45)).isoformat(),
                "IsClosed": str(closed).lower(),
                "CreatedDate": c_iso,
                "LastModifiedDate": m_iso,
            })
        elif object_name == "Case":
            closed = i % 3 == 0
            rows.append({
                "Id": f"500XX00000{i:05d}",
                "AccountId": acc_id,
                "ContactId": con_id,
                "CaseNumber": f"{100000 + i}",
                "Subject": f"Account onboarding inquiry #{i}",
                "Status": "Closed" if closed else "Escalated",
                "Priority": rng.choice(priorities),
                "Origin": rng.choice(["Email", "Web", "Phone"]),
                "IsClosed": str(closed).lower(),
                "CreatedDate": c_iso,
                "LastModifiedDate": m_iso,
            })
        elif object_name == "Product2":
            rows.append({
                "Id": f"01tXX00000{i:05d}",
                "Name": f"Glynac Compliance Suite Tier {i}",
                "ProductCode": f"GLYN-{i:04d}",
                "Family": rng.choice(["Analytics", "Compliance", "Data Lake"]),
                "IsActive": "true",
                "Description": f"Enterprise wealth telemetry module {i}",
                "CreatedDate": c_iso,
                "LastModifiedDate": m_iso,
            })
        elif object_name == "PricebookEntry":
            rows.append({
                "Id": f"01uXX00000{i:05d}",
                "Pricebook2Id": "01sXX0000000001",
                "Product2Id": prod_id,
                "UnitPrice": round(rng.uniform(500, 25000), 2),
                "IsActive": "true",
                "UseStandardPrice": "false",
                "CreatedDate": c_iso,
                "LastModifiedDate": m_iso,
            })
        elif object_name == "Contract":
            rows.append({
                "Id": f"800XX00000{i:05d}",
                "AccountId": acc_id,
                "ContractNumber": f"CNT-{2026000 + i}",
                "Status": rng.choice(["Draft", "In Approval Process", "Activated"]),
                "StartDate": (date(2026, 1, 1) + timedelta(days=i)).isoformat(),
                "ContractTerm": rng.choice([12, 24, 36]),
                "CreatedDate": c_iso,
                "LastModifiedDate": m_iso,
            })
        elif object_name == "Asset":
            rows.append({
                "Id": f"02iXX00000{i:05d}",
                "AccountId": acc_id,
                "Product2Id": prod_id,
                "Name": f"Cluster License #{i}",
                "SerialNumber": f"SN-GLYN-{i:06d}",
                "Status": rng.choice(["Purchased", "Installed", "Registered"]),
                "Price": round(rng.uniform(2500, 120000), 2),
                "Quantity": rng.randint(1, 25),
                "PurchaseDate": (date(2026, 2, 1) + timedelta(days=i)).isoformat(),
                "CreatedDate": c_iso,
                "LastModifiedDate": m_iso,
            })
    return rows


def _maybe_rate_limit() -> None:
    with _LOCK:
        MOCK_STATE["request_counter"] += 1
        every = int(MOCK_STATE["rate_limit_every"])
        cnt = MOCK_STATE["request_counter"]
    if every > 0 and cnt % every == 0:
        raise HTTPException(
            status_code=429,
            detail=[{"message": "TotalRequests Limit exceeded", "errorCode": "REQUEST_LIMIT_EXCEEDED"}],
            headers={"Retry-After": "1"},
        )


def _check_auth(authorization: Optional[str]) -> None:
    if not authorization or not authorization.startswith("Bearer "):
        raise HTTPException(status_code=401, detail="Invalid or missing Bearer token")


class QueryJobCreate(BaseModel):
    operation: str = "query"
    query: str
    contentType: str = "CSV"


class IngestJobCreate(BaseModel):
    object: str
    operation: str = "insert"
    contentType: str = "CSV"


class MockConfigUpdate(BaseModel):
    records_per_object: Optional[int] = None
    rate_limit_every: Optional[int] = None
    poll_delay_calls: Optional[int] = None


@app.get("/health")
def health() -> Dict[str, Any]:
    return {"status": "healthy", "service": "salesforce_mock", **MOCK_STATE}


@app.post("/mock/config")
def update_mock_config(cfg: MockConfigUpdate) -> Dict[str, Any]:
    with _LOCK:
        if cfg.records_per_object is not None:
            MOCK_STATE["records_per_object"] = max(1, cfg.records_per_object)
        if cfg.rate_limit_every is not None:
            MOCK_STATE["rate_limit_every"] = max(0, cfg.rate_limit_every)
        if cfg.poll_delay_calls is not None:
            MOCK_STATE["poll_delay_calls"] = max(0, cfg.poll_delay_calls)
        return dict(MOCK_STATE)


@app.post("/services/oauth2/token")
async def oauth_token(request: Request) -> Dict[str, Any]:
    base_url = str(request.base_url).rstrip("/")
    return {
        "access_token": f"00DXX0000008MOCK!{uuid.uuid4().hex}",
        "instance_url": base_url,
        "token_type": "Bearer",
        "issued_at": str(int(time.time() * 1000)),
    }


@app.post("/services/data/{api_version}/jobs/query")
def create_query_job(
    api_version: str,
    body: QueryJobCreate,
    authorization: Optional[str] = Header(default=None),
) -> Dict[str, Any]:
    _check_auth(authorization)
    _maybe_rate_limit()
    tokens = body.query.strip().split()
    object_name = tokens[-1] if tokens else "Account"
    job_id = f"750XX{uuid.uuid4().hex[:13].upper()}"
    rows = _generate_rows(object_name, int(MOCK_STATE["records_per_object"]))
    job = {
        "id": job_id,
        "operation": body.operation,
        "object": object_name,
        "createdDate": datetime.now(timezone.utc).isoformat(),
        "state": "UploadComplete",
        "contentType": "CSV",
        "apiVersion": api_version,
        "numberRecordsProcessed": len(rows),
        "_rows": rows,
        "_polls": 0,
    }
    _JOBS[job_id] = job
    return {k: v for k, v in job.items() if not k.startswith("_")}


@app.get("/services/data/{api_version}/jobs/query/{job_id}")
def get_query_job(
    api_version: str,
    job_id: str,
    authorization: Optional[str] = Header(default=None),
) -> Dict[str, Any]:
    _check_auth(authorization)
    _maybe_rate_limit()
    job = _JOBS.get(job_id)
    if not job:
        raise HTTPException(status_code=404, detail="Job not found")
    job["_polls"] += 1
    delay_calls = int(MOCK_STATE["poll_delay_calls"])
    if job["_polls"] <= delay_calls:
        job["state"] = "InProgress"
    else:
        job["state"] = "JobComplete"
    return {k: v for k, v in job.items() if not k.startswith("_")}


@app.get("/services/data/{api_version}/jobs/query/{job_id}/results")
def get_query_results(
    api_version: str,
    job_id: str,
    locator: Optional[str] = Query(default=None),
    maxRecords: int = Query(default=250, ge=1, le=50000),
    authorization: Optional[str] = Header(default=None),
) -> Response:
    _check_auth(authorization)
    _maybe_rate_limit()
    job = _JOBS.get(job_id)
    if not job:
        raise HTTPException(status_code=404, detail="Job not found")
    rows: List[Dict[str, Any]] = job["_rows"]
    start = int(locator) if locator and locator != "null" else 0
    end = min(start + maxRecords, len(rows))
    chunk = rows[start:end]
    next_locator = str(end) if end < len(rows) else "null"

    buf = io.StringIO()
    if chunk:
        writer = csv.DictWriter(buf, fieldnames=list(chunk[0].keys()))
        writer.writeheader()
        writer.writerows(chunk)
    return PlainTextResponse(
        content=buf.getvalue(),
        headers={
            "Sforce-Locator": next_locator,
            "Sforce-NumberOfRecords": str(len(chunk)),
        },
        media_type="text/csv",
    )


@app.post("/services/data/{api_version}/jobs/ingest")
def create_ingest_job(
    api_version: str,
    body: IngestJobCreate,
    authorization: Optional[str] = Header(default=None),
) -> Dict[str, Any]:
    _check_auth(authorization)
    job_id = f"750ING{uuid.uuid4().hex[:12].upper()}"
    job = {
        "id": job_id,
        "object": body.object,
        "operation": body.operation,
        "state": "Open",
        "contentType": body.contentType,
        "numberRecordsProcessed": 0,
    }
    _INGEST_JOBS[job_id] = job
    return job


@app.put("/services/data/{api_version}/jobs/ingest/{job_id}/batches")
async def upload_ingest_batch(
    api_version: str,
    job_id: str,
    request: Request,
    authorization: Optional[str] = Header(default=None),
) -> Response:
    _check_auth(authorization)
    job = _INGEST_JOBS.get(job_id)
    if not job:
        raise HTTPException(status_code=404, detail="Ingest job not found")
    raw = (await request.body()).decode("utf-8", errors="replace")
    lines = max(0, len([ln for ln in raw.splitlines() if ln.strip()]) - 1)
    job["numberRecordsProcessed"] += lines
    return Response(status_code=201)


@app.patch("/services/data/{api_version}/jobs/ingest/{job_id}")
def close_ingest_job(
    api_version: str,
    job_id: str,
    body: Dict[str, Any],
    authorization: Optional[str] = Header(default=None),
) -> Dict[str, Any]:
    _check_auth(authorization)
    job = _INGEST_JOBS.get(job_id)
    if not job:
        raise HTTPException(status_code=404, detail="Ingest job not found")
    state = body.get("state", "UploadComplete")
    job["state"] = "JobComplete" if state == "UploadComplete" else state
    return job
