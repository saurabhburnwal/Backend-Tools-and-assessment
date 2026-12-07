# Slack Dual-Mode Compliance Ingestion Engine (BE-3)

Dual-mode ingestion service supporting **Mode 1: Parallel Historical Backfill** (`channels`, `users`, `messages`, `threads`, `files`, `reactions`) and **Mode 2: Real-Time WebSocket / Events API Streaming** (`<1s` latency), landing compressed Parquet files in **MinIO** (`/slack/historical/` and `/slack/realtime/`) and populating **ClickHouse** `ReplacingMergeTree` tables + `v_slack_compliance_timeline`.

## Quick Start

```bash
docker compose up -d --build
curl http://localhost:5300/health
open http://localhost:5300/
```

## Testing

```bash
# Unit tests (inside container)
docker exec slack_dual_etl python -m unittest discover -s tests -v

# Live E2E test (historical + pause/resume + <1s realtime WebSocket + kill -9 crash recovery)
python3 scripts/e2e_test.py http://localhost:5300
```
