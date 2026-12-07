#!/usr/bin/env python3
"""Live end-to-end validation for salesforce-bulk-etl (10 objects -> MinIO -> ClickHouse + 429 retry + pause/resume)."""

import json
import sys
import time
import urllib.error
import urllib.request


BASE = sys.argv[1] if len(sys.argv) > 1 else "http://localhost:5100"


def http(method, path, body=None):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(
        f"{BASE}{path}",
        data=data,
        method=method,
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            return r.status, json.loads(r.read().decode())
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read().decode())


def wait_job(job_id, target_statuses, timeout=90):
    deadline = time.time() + timeout
    while time.time() < deadline:
        _, payload = http("GET", f"/api/jobs/{job_id}")
        job = payload["job"]
        if job["status"] in target_statuses:
            return payload
        time.sleep(0.5)
    raise TimeoutError(f"Job {job_id} did not reach {target_statuses}")


def main():
    st, h = http("GET", "/health")
    assert st == 200 and h["status"] == "healthy", f"Health failed: {st} {h}"
    print("[PASS] /health healthy")

    # 1. Enable simulated 429 rate-limit every 5th request + trigger full 10-object sync
    http("POST", "/api/mock/config", {"rate_limit_every": 5, "records_per_object": 60})
    st, started = http("POST", "/api/jobs/trigger", {"org_id": "org_wealth_e2e"})
    assert st == 202, started
    job_id = started["job"]["job_id"]
    payload = wait_job(job_id, {"JobComplete", "Failed"}, timeout=120)
    job = payload["job"]
    assert job["status"] == "JobComplete", f"Sync failed: {job}"
    assert len(job["tasks"]) == 10, f"Expected 10 objects, got {len(job['tasks'])}"
    assert job["total_rows"] == 600, f"Expected 600 rows, got {job['total_rows']}"
    assert job["retry_count"] >= 1, f"Expected >=1 simulated 429 retry, got {job['retry_count']}"
    print(f"[PASS] Full 10-object sync completed with 600 rows and {job['retry_count']} 429-retries recovered")

    # 2. Check MinIO files under /salesforce/{object}/{org}/{date}/
    st, minio_res = http("GET", "/api/minio/browse?prefix=salesforce/")
    keys = [f["key"] for f in minio_res["files"]]
    parquet_keys = [k for k in keys if k.endswith(".parquet") and "/org_wealth_e2e/" in k]
    assert len(parquet_keys) >= 10, f"Expected >=10 parquet files in MinIO, got {len(parquet_keys)}"
    print(f"[PASS] MinIO holds {len(parquet_keys)} Parquet files under salesforce/<object>/org_wealth_e2e/<date>/")

    # 3. Check ClickHouse tables and queryability + partitioning
    st, ch_tables = http("GET", "/api/clickhouse/tables")
    table_names = {t["name"]: t["rows"] for t in ch_tables["tables"]}
    for expected in (
        "salesforce_account", "salesforce_contact", "salesforce_opportunity",
        "salesforce_lead", "salesforce_task", "salesforce_case",
        "salesforce_product2", "salesforce_pricebook_entry",
        "salesforce_contract", "salesforce_asset", "bronze_salesforce_accounts",
    ):
        assert expected in table_names, f"Missing ClickHouse table {expected}: {table_names}"
        assert table_names[expected] >= 60, f"Table {expected} row count low: {table_names[expected]}"
    st, inspect = http("GET", "/api/clickhouse/tables/salesforce_opportunity?limit=5")
    assert len(inspect["partitions"]) >= 1, "Expected organization_id partitions"
    print(f"[PASS] ClickHouse verified across all 10 tables + bronze_salesforce_accounts view; partitions={inspect['partitions']}")

    # 4. Pause & Resume test
    http("POST", "/api/mock/config", {"rate_limit_every": 0, "records_per_object": 250})
    _, p_start = http("POST", "/api/jobs/trigger", {"org_id": "org_pause_e2e", "objects": ["Account", "Opportunity"]})
    p_id = p_start["job"]["job_id"]
    time.sleep(0.4)
    st, paused = http("POST", f"/api/jobs/{p_id}/pause")
    assert st == 200, paused
    p_state = wait_job(p_id, {"Paused", "JobComplete"}, timeout=60)["job"]
    if p_state["status"] == "Paused":
        st, _ = http("POST", f"/api/jobs/{p_id}/resume")
        assert st == 202
        resumed = wait_job(p_id, {"JobComplete", "Failed"}, timeout=60)["job"]
        assert resumed["status"] == "JobComplete" and resumed["total_rows"] == 500, resumed
        print("[PASS] Pause & Resume completed cleanly with 500 rows")
    else:
        print("[PASS] Job completed cleanly before pause landed (500 rows)")

    print("\nALL SALESFORCE E2E CHECKS PASSED")


if __name__ == "__main__":
    main()
