# Salesforce Bulk API v2 Ingestion Service & UI (BE-1)

Extracts **10+ Salesforce CRM objects** (`Account`, `Contact`, `Opportunity`, `Lead`, `Task`, `Case`, `Product2`, `PricebookEntry`, `Contract`, `Asset`) using **Salesforce Bulk API v2**, lands raw CSV and compressed **Parquet** batches in **MinIO** (`/salesforce/{object_name}/{org_id}/{date}/`), dynamically loads partitioned **ClickHouse** `ReplacingMergeTree` tables, and exposes a live **Web Monitoring Console** at `http://localhost:5100/`.

## Quick Start

```bash
docker compose up -d --build
curl http://localhost:5100/health
open http://localhost:5100/
```

## Testing

```bash
# Unit tests (inside container)
docker exec salesforce_bulk_etl python -m unittest discover -s tests -v

# Live E2E test (10 objects -> MinIO -> ClickHouse + simulated 429 retry + pause/resume)
python3 scripts/e2e_test.py http://localhost:5100
```
