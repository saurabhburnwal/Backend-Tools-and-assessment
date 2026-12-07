"""Configuration settings for the Salesforce Bulk API v2 ingestion service."""

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class Settings:
    app_title: str = os.getenv("APP_TITLE", "Salesforce Bulk API v2 Ingestion Console")
    port: int = int(os.getenv("PORT", "5100"))
    host: str = os.getenv("HOST", "0.0.0.0")

    # Salesforce / Mock Bulk API v2
    sf_auth_url: str = os.getenv("SF_AUTH_URL", "http://salesforce_mock:8101/services/oauth2/token")
    sf_instance_url: str = os.getenv("SF_INSTANCE_URL", "http://salesforce_mock:8101")
    sf_api_version: str = os.getenv("SF_API_VERSION", "v59.0")
    sf_client_id: str = os.getenv("SF_CLIENT_ID", "mock-client-id")
    sf_client_secret: str = os.getenv("SF_CLIENT_SECRET", "mock-client-secret")
    sf_access_token: str = os.getenv("SF_ACCESS_TOKEN", "")
    sf_default_org_id: str = os.getenv("SF_ORG_ID", "org_wealth_001")
    sf_batch_size: int = int(os.getenv("SF_BATCH_SIZE", "250"))
    sf_poll_interval_seconds: float = float(os.getenv("SF_POLL_INTERVAL_SECONDS", "0.3"))
    sf_batch_delay_seconds: float = float(os.getenv("SF_BATCH_DELAY_SECONDS", "0.15"))
    sf_max_workers: int = int(os.getenv("SF_MAX_WORKERS", "4"))

    # Rate limit & exponential backoff
    sf_rate_limit_requests: int = int(os.getenv("SF_RATE_LIMIT_REQUESTS", "100"))
    sf_rate_limit_window_seconds: float = float(os.getenv("SF_RATE_LIMIT_WINDOW_SECONDS", "10.0"))
    sf_max_retries: int = int(os.getenv("SF_MAX_RETRIES", "5"))
    sf_retry_backoff_seconds: float = float(os.getenv("SF_RETRY_backoff_SECONDS", os.getenv("SF_RETRY_BACKOFF_SECONDS", "0.5")))

    # MinIO (S3-compatible)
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

    # Persistent state DB
    state_db_path: str = os.getenv("STATE_DB_PATH", "/app/state/salesforce_jobs.db")


def get_settings() -> Settings:
    return Settings()
