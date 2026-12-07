"""Standalone backfill worker subprocess entry point for kill -9 crash recovery testing."""

import os
import sys

from config import get_settings
from services.clickhouse_service import SlackClickHouseService
from services.historical_engine import HistoricalBackfillEngine
from services.minio_service import SlackMinIOService
from services.state_store import SlackStateStore


def main() -> int:
    with open("/tmp/slack_backfill_worker.pid", "w") as pf:
        pf.write(str(os.getpid()))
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
    engine = HistoricalBackfillEngine(settings, store, minio, clickhouse)
    store.set_mode_status("historical", "running")
    result = engine.run_blocking()
    print(f"Worker exited status={result.get('status')} records={result.get('records_total')}", flush=True)
    return 0 if result.get("status") in ("completed", "paused") else 1


if __name__ == "__main__":
    sys.exit(main())
