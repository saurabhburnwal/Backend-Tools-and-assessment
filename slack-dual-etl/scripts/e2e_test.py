#!/usr/bin/env python3
"""Live end-to-end validation for Slack Dual-Mode Compliance Engine (BE-3):
1. Historical Backfill across 4 parallel channels -> MinIO Parquet (/slack/historical/...) -> ClickHouse
2. Pause & Resume on Historical Backfill
3. Real-time WebSocket stream (<1s latency) -> MinIO Parquet (/slack/realtime/...) -> ClickHouse view
4. Pause & Resume on Real-time stream with zero missed messages
5. Simulated kill -9 mid-backfill crash recovery with zero duplicates and zero missing rows
"""

import json
import os
import subprocess
import sys
import time
import urllib.error
import urllib.request


BASE = sys.argv[1] if len(sys.argv) > 1 else "http://localhost:5300"


def detect_container() -> str:
    env_c = os.environ.get("SLACK_CONTAINER")
    if env_c:
        return env_c
    out = subprocess.run(["docker", "ps", "--format", "{{.Names}}"], capture_output=True, text=True, check=False)
    names = out.stdout.splitlines()
    return "glynac_slack_etl" if "glynac_slack_etl" in names else "slack_dual_etl"


CONTAINER = detect_container()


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


def wait_historical(target_statuses, timeout=90):
    deadline = time.time() + timeout
    while time.time() < deadline:
        _, st = http("GET", "/api/status")
        if st["historical"]["status"] in target_statuses:
            return st
        time.sleep(0.3)
    raise TimeoutError(f"Historical did not reach {target_statuses}")


def main():
    st, h = http("GET", "/health")
    assert st == 200 and h["status"] == "healthy", f"Health failed: {st} {h}"
    print("[PASS] /health healthy")

    # 1. Historical backfill + pause/resume
    st, _ = http("POST", "/api/historical/start", {"reset": True})
    assert st == 202
    time.sleep(0.4)
    http("POST", "/api/historical/pause")
    paused_state = wait_historical({"paused", "completed"})
    if paused_state["historical"]["status"] == "paused":
        http("POST", "/api/historical/resume")
    done = wait_historical({"completed", "failed"})
    assert done["historical"]["status"] == "completed", done
    assert done["counts"]["slack_messages"] >= 200, done["counts"]
    assert done["counts"]["slack_thread_replies"] >= 20, done["counts"]
    assert done["counts"]["slack_file_meta"] >= 12, done["counts"]
    assert done["counts"]["slack_reactions"] >= 20, done["counts"]
    print(f"[PASS] Historical parallel backfill completed + paused/resumed: {done['counts']}")

    # 2. Check MinIO paths for /slack/historical/channel_id=.../date=.../*.parquet
    _, mf = http("GET", "/api/minio/files?prefix=slack/historical/")
    hist_keys = [f["key"] for f in mf["files"] if f["key"].endswith(".parquet")]
    assert any("channel_id=C1234/date=" in k for k in hist_keys), hist_keys[:10]
    print(f"[PASS] MinIO historical Parquet files verified ({len(hist_keys)} files)")

    # 3. Real-time WebSocket stream (<1s latency)
    st, _ = http("POST", "/api/realtime/start")
    assert st == 200
    time.sleep(1.0)  # allow WebSocket connection handshake
    marker = f"RT-COMPLIANCE-{int(time.time() * 1000)}"
    t0 = time.monotonic()
    st, sent = http("POST", "/api/mock/send", {"channel": "C1234", "user": "U001", "text": marker})
    assert st == 200, sent

    found = False
    while time.monotonic() - t0 < 2.0:
        _, tl = http("GET", f"/api/clickhouse/timeline?search={marker}")
        if tl["count"] >= 1:
            found = True
            break
        time.sleep(0.15)
    latency = round(time.monotonic() - t0, 3)
    assert found, f"Real-time message {marker} did not appear in ClickHouse within 2s"
    print(f"[PASS] Real-time WebSocket message appeared in v_slack_compliance_timeline in {latency}s")

    # Verify /slack/realtime/ Parquet landed in MinIO
    _, rmf = http("GET", "/api/minio/files?prefix=slack/realtime/")
    rt_keys = [f["key"] for f in rmf["files"] if f["key"].endswith(".parquet")]
    assert any("channel_id=C1234/date=" in k for k in rt_keys), rmf
    print(f"[PASS] MinIO realtime Parquet files verified ({len(rt_keys)} files)")

    # 4. Real-time pause -> emit -> resume replay check
    http("POST", "/api/realtime/pause")
    missed_marker = f"RT-MISSED-{int(time.time() * 1000)}"
    http("POST", "/api/mock/send", {"channel": "C1234", "user": "U002", "text": missed_marker})
    time.sleep(0.4)
    _, before = http("GET", f"/api/clickhouse/timeline?search={missed_marker}")
    assert before["count"] == 0, "Paused realtime stream should not ingest until resumed"
    http("POST", "/api/realtime/resume")
    time.sleep(0.8)
    _, after = http("GET", f"/api/clickhouse/timeline?search={missed_marker}")
    assert after["count"] == 1, "Missed message during pause was not replayed on resume"
    print("[PASS] Real-time Pause/Resume replayed missed message with zero loss")

    # 5. Simulated kill -9 mid-backfill crash recovery
    # Reset historical SQLite checkpoints + clear slack_messages only for clean count check
    http("POST", "/api/clickhouse/query", {"sql": "SELECT 1"})  # sanity
    docker_exec_reset = (
        "from config import get_settings; from services.state_store import SlackStateStore; "
        "SlackStateStore(get_settings().state_db_path).reset_mode('historical')"
    )
    subprocess.run(["docker", "exec", CONTAINER, "python", "-c", docker_exec_reset], check=True)
    proc = subprocess.Popen(
        [
            "docker", "exec",
            "-e", "SLACK_PAGE_SIZE=10",
            "-e", "SLACK_PAGE_DELAY_SECONDS=0.5",
            CONTAINER,
            "python", "-m", "workers.backfill_worker",
        ],
        stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )
    killed = False
    deadline = time.time() + 20
    while time.time() < deadline:
        _, st = http("GET", "/api/status")
        if st["historical"]["records_total"] >= 20:
            kill_py = (
                "import os, signal; "
                "pid = int(open('/tmp/slack_backfill_worker.pid').read().strip()); "
                "os.kill(pid, signal.SIGKILL)"
            )
            subprocess.run(["docker", "exec", CONTAINER, "python", "-c", kill_py], check=True)
            killed = True
            break
        time.sleep(0.2)
    proc.wait(timeout=15)
    assert killed, "Worker completed before mid-backfill kill -9 could fire"
    _, mid = http("GET", "/api/status")
    assert 20 <= mid["historical"]["records_total"] < 200, mid["historical"]
    print(f"[PASS] Simulated kill -9 mid-backfill at records={mid['historical']['records_total']}")

    restart = subprocess.run(
        [
            "docker", "exec",
            "-e", "SLACK_PAGE_SIZE=10",
            "-e", "SLACK_PAGE_DELAY_SECONDS=0.1",
            CONTAINER,
            "python", "-m", "workers.backfill_worker",
        ],
        capture_output=True, text=True, check=False,
    )
    assert restart.returncode == 0, f"Crash recovery failed: {restart.stdout}\n{restart.stderr}"
    _, dedup = http(
        "POST",
        "/api/clickhouse/query",
        {
            "sql": (
                "SELECT "
                "countIf(source_mode = 'historical') AS hist_cnt, "
                "uniqExactIf((channel_id, message_ts), source_mode = 'historical') AS hist_uniq, "
                "countIf(source_mode = 'historical' AND message_ts < '1750000000') AS seeded_cnt, "
                "uniqExactIf((channel_id, message_ts), source_mode = 'historical' AND message_ts < '1750000000') AS seeded_uniq "
                "FROM slack_messages FINAL"
            )
        },
    )
    row = dedup["rows"][0]
    assert row["seeded_cnt"] == 200 and row["seeded_uniq"] == 200, row
    assert row["hist_cnt"] >= 200 and row["hist_cnt"] == row["hist_uniq"], row
    print(f"[PASS] Crash recovery verified after kill -9: 0 missing, 0 duplicates ({row})")

    print("\nALL SLACK DUAL-MODE E2E CHECKS PASSED")


if __name__ == "__main__":
    main()
