"""ClickHouse tables & v_slack_compliance_timeline analytical view over MinIO Parquet."""

import re
import threading
from typing import Any, Dict, List

import clickhouse_connect


class SlackClickHouseService:
    def __init__(
        self,
        host: str,
        port: int,
        username: str,
        password: str,
        database: str,
        minio_endpoint: str,
        minio_access_key: str,
        minio_secret_key: str,
        minio_bucket: str,
    ):
        self.host = host
        self.port = port
        self.username = username
        self.password = password
        self.database = database
        self.minio_endpoint = minio_endpoint.rstrip("/")
        self.minio_access_key = minio_access_key
        self.minio_secret_key = minio_secret_key
        self.minio_bucket = minio_bucket
        self._schema_lock = threading.Lock()
        self._schema_ready = False
        self._local = threading.local()

    def _client(self, database: str = "default"):
        cache = getattr(self._local, "clients", None)
        if cache is None:
            cache = {}
            self._local.clients = cache
        client = cache.get(database)
        if client is None:
            client = clickhouse_connect.get_client(
                host=self.host,
                port=self.port,
                username=self.username,
                password=self.password,
                database=database,
                connect_timeout=10,
                send_receive_timeout=60,
            )
            cache[database] = client
        return client

    def health_check(self) -> Dict[str, Any]:
        try:
            ver = self._client().command("SELECT version()")
            return {"healthy": True, "version": str(ver)}
        except Exception as exc:
            return {"healthy": False, "error": str(exc)}

    def ensure_schema(self, force: bool = False) -> None:
        if self._schema_ready and not force:
            return
        with self._schema_lock:
            if self._schema_ready and not force:
                return
            self._apply_schema()
            self._schema_ready = True

    def _apply_schema(self) -> None:
        client = self._client()
        client.command(f"CREATE DATABASE IF NOT EXISTS {self.database}")
        db = self.database
        c = self._client(db)

        c.command(
            """
            CREATE TABLE IF NOT EXISTS slack_channels (
                channel_id String,
                name String,
                is_private Bool,
                topic Nullable(String),
                purpose Nullable(String),
                num_members Int64,
                _ingested_at DateTime64(3, 'UTC')
            ) ENGINE = ReplacingMergeTree(_ingested_at)
            ORDER BY channel_id
            """
        )
        c.command(
            """
            CREATE TABLE IF NOT EXISTS slack_users (
                user_id String,
                username String,
                real_name String,
                email Nullable(String),
                role Nullable(String),
                is_bot Bool,
                _ingested_at DateTime64(3, 'UTC')
            ) ENGINE = ReplacingMergeTree(_ingested_at)
            ORDER BY user_id
            """
        )
        c.command(
            """
            CREATE TABLE IF NOT EXISTS slack_messages (
                channel_id String,
                message_ts String,
                user_id String,
                text String,
                thread_ts Nullable(String),
                reply_count Int64,
                source_mode String,
                processing_date String,
                event_time DateTime64(3, 'UTC'),
                _ingested_at DateTime64(3, 'UTC')
            ) ENGINE = ReplacingMergeTree(_ingested_at)
            PARTITION BY (source_mode, processing_date)
            ORDER BY (channel_id, message_ts)
            """
        )
        c.command(
            """
            CREATE TABLE IF NOT EXISTS slack_thread_replies (
                channel_id String,
                thread_ts String,
                reply_ts String,
                user_id String,
                text String,
                source_mode String,
                _ingested_at DateTime64(3, 'UTC')
            ) ENGINE = ReplacingMergeTree(_ingested_at)
            ORDER BY (channel_id, thread_ts, reply_ts)
            """
        )
        c.command(
            """
            CREATE TABLE IF NOT EXISTS slack_file_meta (
                channel_id String,
                file_id String,
                message_ts String,
                user_id String,
                filename String,
                mimetype String,
                size_bytes Int64,
                _ingested_at DateTime64(3, 'UTC')
            ) ENGINE = ReplacingMergeTree(_ingested_at)
            ORDER BY (channel_id, file_id)
            """
        )
        c.command(
            """
            CREATE TABLE IF NOT EXISTS slack_reactions (
                channel_id String,
                message_ts String,
                reaction_name String,
                user_id String,
                source_mode String,
                _ingested_at DateTime64(3, 'UTC')
            ) ENGINE = ReplacingMergeTree(_ingested_at)
            ORDER BY (channel_id, message_ts, reaction_name, user_id)
            """
        )
        c.command(
            """
            CREATE OR REPLACE VIEW v_slack_compliance_timeline AS
            SELECT
                m.event_time AS event_time,
                m.source_mode AS source_mode,
                m.processing_date AS processing_date,
                m.channel_id AS channel_id,
                coalesce(ch.name, m.channel_id) AS channel_name,
                m.user_id AS user_id,
                coalesce(u.real_name, u.username, m.user_id) AS user_name,
                u.email AS user_email,
                m.message_ts AS message_ts,
                m.text AS message_text,
                m.thread_ts AS thread_ts,
                m.reply_count AS reply_count,
                coalesce(r.reactions_list, '') AS reactions
            FROM (SELECT * FROM slack_messages FINAL) AS m
            LEFT JOIN (SELECT * FROM slack_channels FINAL) AS ch ON m.channel_id = ch.channel_id
            LEFT JOIN (SELECT * FROM slack_users FINAL) AS u ON m.user_id = u.user_id
            LEFT JOIN (
                SELECT
                    channel_id,
                    message_ts,
                    arrayStringConcat(groupArray(concat(reaction_name, ':', user_id)), ', ') AS reactions_list
                FROM (SELECT * FROM slack_reactions FINAL)
                GROUP BY channel_id, message_ts
            ) AS r ON m.channel_id = r.channel_id AND m.message_ts = r.message_ts
            ORDER BY m.event_time DESC, m.message_ts DESC
            """
        )

    def ingest_parquet_key(self, table_name: str, key: str) -> None:
        if not key:
            return
        self.ensure_schema()
        c = self._client(self.database)
        url = f"{self.minio_endpoint}/{self.minio_bucket}/{key}"
        c.command(
            f"INSERT INTO {table_name} "
            f"SELECT * FROM s3('{url}', '{self.minio_access_key}', '{self.minio_secret_key}', 'Parquet')"
        )

    def get_counts(self) -> Dict[str, int]:
        self.ensure_schema()
        c = self._client(self.database)
        out = {}
        for tbl in (
            "slack_channels",
            "slack_users",
            "slack_messages",
            "slack_thread_replies",
            "slack_file_meta",
            "slack_reactions",
        ):
            out[tbl] = int(c.command(f"SELECT count() FROM {tbl} FINAL"))
        out["v_slack_compliance_timeline"] = int(c.command("SELECT count() FROM v_slack_compliance_timeline"))
        return out

    def query_timeline(self, channel_id: str = "", search: str = "", limit: int = 100) -> List[Dict[str, Any]]:
        self.ensure_schema()
        c = self._client(self.database)
        clauses = []
        params: Dict[str, Any] = {"lim": int(limit)}
        if channel_id:
            clauses.append("channel_id = %(cid)s")
            params["cid"] = channel_id
        if search:
            clauses.append("positionCaseInsensitive(message_text, %(q)s) > 0")
            params["q"] = search
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        res = c.query(f"SELECT * FROM v_slack_compliance_timeline {where} LIMIT %(lim)s", parameters=params)
        return [
            {col: (val.isoformat() if hasattr(val, "isoformat") else val) for col, val in zip(res.column_names, r)}
            for r in res.result_rows
        ]

    def run_select(self, sql: str) -> Dict[str, Any]:
        cleaned = sql.strip().rstrip(";")
        if not re.match(r"^(SELECT|SHOW|DESCRIBE)\b", cleaned, re.IGNORECASE):
            raise ValueError("Only read-only SELECT, SHOW, or DESCRIBE queries allowed")
        if ";" in cleaned:
            raise ValueError("Single SQL statement only")
        res = self._client(self.database).query(cleaned)
        rows = [
            {col: (val.isoformat() if hasattr(val, "isoformat") else val) for col, val in zip(res.column_names, r)}
            for r in res.result_rows[:200]
        ]
        return {"columns": list(res.column_names), "row_count": len(rows), "rows": rows}
