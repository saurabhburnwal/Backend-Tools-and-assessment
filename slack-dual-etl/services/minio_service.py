"""MinIO Parquet writer for Slack historical and real-time streams."""

import io
from datetime import datetime, timezone
from typing import Any, Dict, List

import boto3
import pyarrow as pa
import pyarrow.parquet as pq
from botocore.client import Config as BotoConfig
from botocore.exceptions import ClientError


SCHEMAS: Dict[str, pa.Schema] = {
    "channels": pa.schema([
        pa.field("channel_id", pa.string(), nullable=False),
        pa.field("name", pa.string(), nullable=False),
        pa.field("is_private", pa.bool_(), nullable=False),
        pa.field("topic", pa.string(), nullable=True),
        pa.field("purpose", pa.string(), nullable=True),
        pa.field("num_members", pa.int64(), nullable=False),
        pa.field("_ingested_at", pa.timestamp("ms", tz="UTC"), nullable=False),
    ]),
    "users": pa.schema([
        pa.field("user_id", pa.string(), nullable=False),
        pa.field("username", pa.string(), nullable=False),
        pa.field("real_name", pa.string(), nullable=False),
        pa.field("email", pa.string(), nullable=True),
        pa.field("role", pa.string(), nullable=True),
        pa.field("is_bot", pa.bool_(), nullable=False),
        pa.field("_ingested_at", pa.timestamp("ms", tz="UTC"), nullable=False),
    ]),
    "messages": pa.schema([
        pa.field("channel_id", pa.string(), nullable=False),
        pa.field("message_ts", pa.string(), nullable=False),
        pa.field("user_id", pa.string(), nullable=False),
        pa.field("text", pa.string(), nullable=False),
        pa.field("thread_ts", pa.string(), nullable=True),
        pa.field("reply_count", pa.int64(), nullable=False),
        pa.field("source_mode", pa.string(), nullable=False),
        pa.field("processing_date", pa.string(), nullable=False),
        pa.field("event_time", pa.timestamp("ms", tz="UTC"), nullable=False),
        pa.field("_ingested_at", pa.timestamp("ms", tz="UTC"), nullable=False),
    ]),
    "threads": pa.schema([
        pa.field("channel_id", pa.string(), nullable=False),
        pa.field("thread_ts", pa.string(), nullable=False),
        pa.field("reply_ts", pa.string(), nullable=False),
        pa.field("user_id", pa.string(), nullable=False),
        pa.field("text", pa.string(), nullable=False),
        pa.field("source_mode", pa.string(), nullable=False),
        pa.field("_ingested_at", pa.timestamp("ms", tz="UTC"), nullable=False),
    ]),
    "files": pa.schema([
        pa.field("channel_id", pa.string(), nullable=False),
        pa.field("file_id", pa.string(), nullable=False),
        pa.field("message_ts", pa.string(), nullable=False),
        pa.field("user_id", pa.string(), nullable=False),
        pa.field("filename", pa.string(), nullable=False),
        pa.field("mimetype", pa.string(), nullable=False),
        pa.field("size_bytes", pa.int64(), nullable=False),
        pa.field("_ingested_at", pa.timestamp("ms", tz="UTC"), nullable=False),
    ]),
    "reactions": pa.schema([
        pa.field("channel_id", pa.string(), nullable=False),
        pa.field("message_ts", pa.string(), nullable=False),
        pa.field("reaction_name", pa.string(), nullable=False),
        pa.field("user_id", pa.string(), nullable=False),
        pa.field("source_mode", pa.string(), nullable=False),
        pa.field("_ingested_at", pa.timestamp("ms", tz="UTC"), nullable=False),
    ]),
}


class SlackMinIOService:
    def __init__(self, endpoint_url: str, access_key: str, secret_key: str, bucket: str):
        self.endpoint_url = endpoint_url.rstrip("/")
        self.access_key = access_key
        self.secret_key = secret_key
        self.bucket = bucket
        self.s3 = boto3.client(
            "s3",
            endpoint_url=self.endpoint_url,
            aws_access_key_id=access_key,
            aws_secret_access_key=secret_key,
            config=BotoConfig(signature_version="s3v4", s3={"addressing_style": "path"}),
            region_name="us-east-1",
        )

    def ensure_bucket(self) -> None:
        try:
            self.s3.head_bucket(Bucket=self.bucket)
        except ClientError:
            try:
                self.s3.create_bucket(Bucket=self.bucket)
            except ClientError as exc:
                if exc.response.get("Error", {}).get("Code", "") not in ("BucketAlreadyOwnedByYou", "BucketAlreadyExists"):
                    raise

    def write_parquet_rows(self, kind: str, key: str, rows: List[Dict[str, Any]]) -> str:
        if not rows:
            return ""
        self.ensure_bucket()
        schema = SCHEMAS[kind]
        cols: Dict[str, List[Any]] = {name: [] for name in schema.names}
        for r in rows:
            for name in schema.names:
                cols[name].append(r.get(name))
        arrays = [pa.array(cols[f.name], type=f.type) for f in schema]
        table = pa.Table.from_arrays(arrays, schema=schema)
        buf = io.BytesIO()
        pq.write_table(table, buf, compression="snappy")
        buf.seek(0)
        self.s3.put_object(
            Bucket=self.bucket,
            Key=key,
            Body=buf.getvalue(),
            ContentType="application/octet-stream",
        )
        return key

    def list_files(self, prefix: str = "slack/", max_keys: int = 5000) -> List[Dict[str, Any]]:
        self.ensure_bucket()
        paginator = self.s3.get_paginator("list_objects_v2")
        items: List[Dict[str, Any]] = []
        for page in paginator.paginate(Bucket=self.bucket, Prefix=prefix, PaginationConfig={"MaxItems": max_keys}):
            for obj in page.get("Contents", []):
                items.append(
                    {
                        "key": obj["Key"],
                        "size_bytes": obj["Size"],
                        "last_modified": obj["LastModified"].isoformat(),
                    }
                )
        items.sort(key=lambda x: x["last_modified"], reverse=True)
        return items

    def preview_file(self, key: str, max_rows: int = 25) -> Dict[str, Any]:
        obj = self.s3.get_object(Bucket=self.bucket, Key=key)
        table = pq.read_table(io.BytesIO(obj["Body"].read()))
        rows = [
            {k: (v.isoformat() if hasattr(v, "isoformat") else v) for k, v in r.items()}
            for r in table.slice(0, max_rows).to_pylist()
        ]
        return {
            "key": key,
            "total_rows": table.num_rows,
            "columns": table.column_names,
            "rows": rows,
        }
