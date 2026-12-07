"""ClickHouse auto-schema DDL, MinIO S3 Parquet ingestion, and inspection queries."""

import re
import threading
from typing import Any, Dict, List

import clickhouse_connect

from services.object_schemas import SALESFORCE_OBJECTS, SalesforceObjectSpec


class ClickHouseService:
    """Dynamically creates partitioned ReplacingMergeTree tables and ingests Parquet from MinIO."""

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
            client = self._client()
            res = client.command("SELECT version()")
            return {"healthy": True, "version": str(res)}
        except Exception as exc:
            return {"healthy": False, "error": str(exc)}

    def ensure_database(self) -> None:
        client = self._client()
        client.command(f"CREATE DATABASE IF NOT EXISTS {self.database}")

    def ensure_object_table(self, spec: SalesforceObjectSpec) -> str:
        self.ensure_database()
        client = self._client(self.database)
        cols = [f"`{f.name}` Nullable({f.ch_type})" if f.name != "Id" else "`Id` String" for f in spec.fields]
        cols.extend(
            [
                "`organization_id` String",
                "`created_date` Date",
                "`_job_id` String",
                "`_batch_number` Int64",
                "`_extracted_at` DateTime64(3, 'UTC')",
            ]
        )
        ddl = (
            f"CREATE TABLE IF NOT EXISTS {self.database}.{spec.table_name} (\n  "
            + ",\n  ".join(cols)
            + "\n)\nENGINE = ReplacingMergeTree(_extracted_at)\n"
            + "PARTITION BY (organization_id, toYYYYMM(created_date))\n"
            + "PRIMARY KEY (organization_id, Id)\n"
            + "ORDER BY (organization_id, Id)"
        )
        client.command(ddl)

        if spec.object_name == "Account":
            client.command(
                f"CREATE OR REPLACE VIEW {self.database}.bronze_salesforce_accounts AS "
                f"SELECT * FROM {self.database}.salesforce_account FINAL"
            )
        return spec.table_name

    def ingest_minio_parquet(self, spec: SalesforceObjectSpec, minio_prefix: str) -> int:
        self.ensure_object_table(spec)
        client = self._client(self.database)
        s3_url = f"{self.minio_endpoint}/{self.minio_bucket}/{minio_prefix}/*.parquet"
        col_names = [f"`{f.name}`" for f in spec.fields] + [
            "`organization_id`",
            "`created_date`",
            "`_job_id`",
            "`_batch_number`",
            "`_extracted_at`",
        ]
        cols_sql = ", ".join(col_names)
        insert_sql = (
            f"INSERT INTO {self.database}.{spec.table_name} ({cols_sql}) "
            f"SELECT {cols_sql} FROM s3('{s3_url}', '{self.minio_access_key}', '{self.minio_secret_key}', 'Parquet') "
            f"SETTINGS input_format_parquet_allow_missing_columns = 1"
        )
        client.command(insert_sql)
        return int(client.command(f"SELECT count() FROM {self.database}.{spec.table_name} FINAL"))

    def list_tables(self) -> List[Dict[str, Any]]:
        self.ensure_database()
        client = self._client(self.database)
        rows = client.query(
            "SELECT name, engine, total_rows, total_bytes "
            "FROM system.tables WHERE database = %(db)s ORDER BY name",
            parameters={"db": self.database},
        ).result_rows
        result = []
        for name, engine, total_rows, total_bytes in rows:
            final_rows = total_rows or 0
            if "MergeTree" in (engine or ""):
                final_rows = int(client.command(f"SELECT count() FROM {self.database}.`{name}` FINAL"))
            elif engine == "View":
                final_rows = int(client.command(f"SELECT count() FROM {self.database}.`{name}`"))
            result.append(
                {
                    "name": name,
                    "engine": engine,
                    "rows": final_rows,
                    "bytes": int(total_bytes or 0),
                }
            )
        return result

    def inspect_table(self, table_name: str, limit: int = 50) -> Dict[str, Any]:
        if not re.match(r"^[a-zA-Z0-9_]+$", table_name):
            raise ValueError("Invalid table name")
        self.ensure_database()
        client = self._client(self.database)
        schema_rows = client.query(f"DESCRIBE TABLE {self.database}.`{table_name}`").result_rows
        partitions = client.query(
            "SELECT partition, sum(rows) AS rows FROM system.parts "
            "WHERE database = %(db)s AND table = %(tbl)s AND active = 1 "
            "GROUP BY partition ORDER BY partition",
            parameters={"db": self.database, "tbl": table_name},
        ).result_rows
        engine_row = client.query(
            "SELECT engine FROM system.tables WHERE database = %(db)s AND name = %(tbl)s",
            parameters={"db": self.database, "tbl": table_name},
        ).result_rows
        final_clause = "FINAL" if engine_row and "MergeTree" in engine_row[0][0] else ""
        res = client.query(f"SELECT * FROM {self.database}.`{table_name}` {final_clause} LIMIT {int(limit)}")
        total = int(client.command(f"SELECT count() FROM {self.database}.`{table_name}` {final_clause}"))
        rows = [
            {col: (val.isoformat() if hasattr(val, "isoformat") else str(val) if type(val).__name__ == "Decimal" else val)
             for col, val in zip(res.column_names, r)}
            for r in res.result_rows
        ]
        return {
            "table": table_name,
            "total_rows": total,
            "schema": [{"name": r[0], "type": r[1]} for r in schema_rows],
            "partitions": [{"partition": p[0], "rows": int(p[1])} for p in partitions],
            "rows": rows,
        }

    def run_select_query(self, sql: str) -> Dict[str, Any]:
        cleaned = sql.strip().rstrip(";")
        if not re.match(r"^(SELECT|SHOW|DESCRIBE)\b", cleaned, re.IGNORECASE):
            raise ValueError("Only read-only SELECT, SHOW, or DESCRIBE queries are allowed")
        if ";" in cleaned:
            raise ValueError("Multiple SQL statements are not allowed")
        client = self._client(self.database)
        res = client.query(cleaned)
        rows = [
            {col: (val.isoformat() if hasattr(val, "isoformat") else str(val) if type(val).__name__ == "Decimal" else val)
             for col, val in zip(res.column_names, r)}
            for r in res.result_rows[:200]
        ]
        return {"columns": list(res.column_names), "row_count": len(rows), "rows": rows}
