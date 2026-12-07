"""MinIO (S3) storage service for landing raw Bulk v2 CSV batches and typed Parquet files."""

import csv
import io
from datetime import date, datetime, timezone
from typing import Any, Dict, List, Optional, Tuple

import boto3
import pyarrow as pa
import pyarrow.parquet as pq
from botocore.client import Config as BotoConfig
from botocore.exceptions import ClientError

from services.object_schemas import SalesforceObjectSpec


def _parse_value(raw: str, arrow_type: pa.DataType) -> Any:
    if raw is None or raw == "":
        return None
    if pa.types.is_boolean(arrow_type):
        return raw.strip().lower() in ("true", "1", "yes")
    if pa.types.is_integer(arrow_type):
        return int(float(raw))
    if pa.types.is_floating(arrow_type):
        return float(raw)
    if pa.types.is_date(arrow_type):
        return date.fromisoformat(raw[:10])
    if pa.types.is_timestamp(arrow_type):
        s = raw.strip().replace("Z", "+00:00")
        dt = datetime.fromisoformat(s)
        return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
    return str(raw)


class MinIOService:
    """Manages bucket initialization, CSV/Parquet landing, and file browsing in MinIO."""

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
                code = exc.response.get("Error", {}).get("Code", "")
                if code not in ("BucketAlreadyOwnedByYou", "BucketAlreadyExists"):
                    raise

    def csv_to_arrow_table(
        self,
        csv_text: str,
        spec: SalesforceObjectSpec,
        org_id: str,
        job_id: str,
        batch_num: int,
        extracted_at: datetime,
    ) -> pa.Table:
        reader = csv.DictReader(io.StringIO(csv_text))
        rows = list(reader)
        schema = spec.arrow_schema()
        columns: Dict[str, List[Any]] = {name: [] for name in schema.names}

        for row in rows:
            for f in spec.fields:
                columns[f.name].append(_parse_value(row.get(f.name, ""), f.arrow_type))
            created_raw = row.get("CreatedDate") or row.get("PurchaseDate") or row.get("StartDate")
            created_dt = _parse_value(created_raw, pa.date32()) if created_raw else extracted_at.date()
            columns["organization_id"].append(org_id)
            columns["created_date"].append(created_dt or extracted_at.date())
            columns["_job_id"].append(job_id)
            columns["_batch_number"].append(batch_num)
            columns["_extracted_at"].append(extracted_at)

        arrays = [pa.array(columns[f.name], type=f.type) for f in schema]
        return pa.Table.from_arrays(arrays, schema=schema)

    def write_batch(
        self,
        spec: SalesforceObjectSpec,
        org_id: str,
        date_str: str,
        job_id: str,
        batch_num: int,
        csv_text: str,
    ) -> Tuple[str, int, List[str]]:
        self.ensure_bucket()
        extracted_at = datetime.now(timezone.utc)
        table = self.csv_to_arrow_table(csv_text, spec, org_id, job_id, batch_num, extracted_at)
        row_count = table.num_rows
        prefix = f"salesforce/{spec.object_name}/{org_id}/{date_str}"
        if row_count == 0:
            return prefix, 0, []

        csv_key = f"{prefix}/batch_{batch_num:04d}.csv"
        parquet_key = f"{prefix}/batch_{batch_num:04d}.parquet"

        self.s3.put_object(
            Bucket=self.bucket,
            Key=csv_key,
            Body=csv_text.encode("utf-8"),
            ContentType="text/csv",
        )

        buf = io.BytesIO()
        pq.write_table(table, buf, compression="snappy")
        buf.seek(0)
        self.s3.put_object(
            Bucket=self.bucket,
            Key=parquet_key,
            Body=buf.getvalue(),
            ContentType="application/octet-stream",
        )
        return prefix, row_count, [csv_key, parquet_key]

    def list_files(self, prefix: str = "salesforce/", max_keys: int = 5000) -> List[Dict[str, Any]]:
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
        raw = obj["Body"].read()
        if key.endswith(".parquet"):
            table = pq.read_table(io.BytesIO(raw))
            sliced = table.slice(0, max_rows)
            records = [
                {k: (v.isoformat() if hasattr(v, "isoformat") else v) for k, v in row.items()}
                for row in sliced.to_pylist()
            ]
            return {
                "key": key,
                "format": "parquet",
                "total_rows": table.num_rows,
                "columns": table.column_names,
                "rows": records,
            }
        text = raw.decode("utf-8", errors="replace")
        if key.endswith(".csv"):
            reader = list(csv.DictReader(io.StringIO(text)))
            return {
                "key": key,
                "format": "csv",
                "total_rows": len(reader),
                "columns": list(reader[0].keys()) if reader else [],
                "rows": reader[:max_rows],
            }
        return {"key": key, "format": "text", "preview": text[:4000]}
