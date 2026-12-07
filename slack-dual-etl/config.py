"""Configuration settings for Slack Dual-Mode Ingestion Engine (BE-3)."""

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class Settings:
    app_title: str = os.getenv("APP_TITLE", "Slack Dual-Mode Compliance Ingestion Engine")
    host: str = os.getenv("HOST", "0.0.0.0")
    port: int = int(os.getenv("PORT", "5300"))

    # Slack API / Mock Server
    slack_api_base_url: str = os.getenv("SLACK_API_BASE_URL", "http://slack_mock:8301/api")
    slack_ws_url: str = os.getenv("SLACK_WS_URL", "ws://slack_mock:8301/ws")
    slack_bot_token: str = os.getenv("SLACK_BOT_TOKEN", "xoxb-mock-compliance-token")
    slack_page_size: int = int(os.getenv("SLACK_PAGE_SIZE", "25"))
    slack_max_workers: int = int(os.getenv("SLACK_MAX_WORKERS", "4"))
    slack_page_delay_seconds: float = float(os.getenv("SLACK_PAGE_DELAY_SECONDS", "0.15"))
    slack_realtime_flush_seconds: float = float(os.getenv("SLACK_REALTIME_FLUSH_SECONDS", "0.25"))

    # MinIO (S3)
    minio_endpoint: str = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
    minio_access_key: str = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
    minio_secret_key: str = os.getenv("MINIO_SECRET_KEY", "minioadmin123")
    minio_bucket: str = os.getenv("MINIO_BUCKET", "glynac-datalake")

    # ClickHouse
    clickhouse_host: str = os.getenv("CLICKHOUSE_HOST", "clickhouse")
    clickhouse_port: int = int(os.getenv("CLICKHOUSE_PORT", "8123"))
    clickhouse_user: str = os.getenv("CLICKHOUSE_USER", "default")
    clickhouse_password: str = os.getenv("CLICKHOUSE_PASSWORD", "clickhouse123")
    clickhouse_database: str = os.getenv("CLICKHOUSE_DATABASE", "glynac")

    # Persistent checkpoint store
    state_db_path: str = os.getenv("STATE_DB_PATH", "/app/state/slack_state.db")


def get_settings() -> Settings:
    return Settings()
