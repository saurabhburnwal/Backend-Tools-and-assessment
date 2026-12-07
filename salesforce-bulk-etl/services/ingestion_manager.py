"""Parallel Bulk v2 ingestion orchestrator with pause/resume checkpoints and retry tracking."""

from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
import logging
import threading
import time
import uuid
from typing import Any, Dict, List, Optional

from config import Settings
from services.clickhouse_service import ClickHouseService
from services.minio_service import MinIOService
from services.object_schemas import DEFAULT_OBJECT_LIST, SALESFORCE_OBJECTS, SalesforceObjectSpec
from services.salesforce_client import SalesforceBulkClient
from services.state_store import StateStore

logger = logging.getLogger(__name__)


class SalesforceIngestionManager:
    """Coordinates parallel Bulk v2 jobs across 10+ Salesforce objects."""

    def __init__(
        self,
        settings: Settings,
        store: StateStore,
        minio: MinIOService,
        clickhouse: ClickHouseService,
    ):
        self.settings = settings
        self.store = store
        self.minio = minio
        self.clickhouse = clickhouse
        self._executor = ThreadPoolExecutor(max_workers=settings.sf_max_workers)
        self._pause_flags: Dict[str, threading.Event] = {}
        self._active_futures: Dict[str, Any] = {}
        self._lock = threading.Lock()

    def _new_pause_event(self, job_id: str) -> threading.Event:
        with self._lock:
            ev = threading.Event()
            self._pause_flags[job_id] = ev
            return ev

    def _get_pause_event(self, job_id: str) -> threading.Event:
        with self._lock:
            if job_id not in self._pause_flags:
                self._pause_flags[job_id] = threading.Event()
            return self._pause_flags[job_id]

    def _log(self, job_id: str, level: str, message: str, object_name: Optional[str] = None) -> None:
        self.store.add_log(job_id, level, message, object_name=object_name)
        prefix = f"[{job_id}]" + (f"[{object_name}]" if object_name else "")
        getattr(logger, level.lower(), logger.info)("%s %s", prefix, message)

    def start_sync(self, org_id: Optional[str] = None, objects: Optional[List[str]] = None) -> Dict[str, Any]:
        target_org = org_id or self.settings.sf_default_org_id
        selected = objects or DEFAULT_OBJECT_LIST
        invalid = [o for o in selected if o not in SALESFORCE_OBJECTS]
        if invalid:
            raise ValueError(f"Unsupported Salesforce objects: {invalid}")

        job_id = f"sf-bulk-{datetime.now(timezone.utc).strftime('%Y%m%d%H%M%S')}-{uuid.uuid4().hex[:6]}"
        pause_ev = self._new_pause_event(job_id)
        job = self.store.create_job(job_id, target_org, selected)
        self._log(job_id, "INFO", f"Bulk sync started for org={target_org} objects={len(selected)}")
        fut = self._executor.submit(self._run_job, job_id, target_org, selected, pause_ev)
        with self._lock:
            self._active_futures[job_id] = fut
        return job

    def pause_job(self, job_id: str) -> Dict[str, Any]:
        job = self.store.get_job(job_id)
        if not job:
            raise KeyError(f"Job {job_id} not found")
        if job["status"] not in ("InProgress", "Pending"):
            raise ValueError(f"Cannot pause job in status={job['status']}")
        self._get_pause_event(job_id).set()
        self.store.update_job(job_id, status="Paused")
        self._log(job_id, "WARNING", "[CHECKPOINT] Pause requested by operator; stopping at batch boundaries")
        with self._lock:
            fut = self._active_futures.get(job_id)
        if fut:
            try:
                fut.result(timeout=15)
            except Exception:
                pass
        return self.store.get_job(job_id)

    def resume_job(self, job_id: str) -> Dict[str, Any]:
        job = self.store.get_job(job_id)
        if not job:
            raise KeyError(f"Job {job_id} not found")
        if job["status"] not in ("Paused", "Failed"):
            raise ValueError(f"Cannot resume job in status={job['status']}")
        with self._lock:
            prev_fut = self._active_futures.get(job_id)
        if prev_fut:
            try:
                prev_fut.result(timeout=15)
            except Exception:
                pass
        pause_ev = self._new_pause_event(job_id)
        self.store.update_job(job_id, status="InProgress", error_message="")
        pending_objs = [t["object_name"] for t in job["tasks"] if t["status"] != "JobComplete"]
        self._log(job_id, "INFO", f"[CHECKPOINT] Resuming job from checkpoints for objects={pending_objs}")
        fut = self._executor.submit(self._run_job, job_id, job["org_id"], pending_objs, pause_ev)
        with self._lock:
            self._active_futures[job_id] = fut
        return self.store.get_job(job_id)

    def _run_job(self, job_id: str, org_id: str, objects: List[str], pause_ev: threading.Event) -> None:
        started = time.monotonic()
        errors: List[str] = []

        with ThreadPoolExecutor(max_workers=self.settings.sf_max_workers) as pool:
            futures = {
                pool.submit(self._extract_single_object, job_id, org_id, obj, pause_ev): obj
                for obj in objects
            }
            for fut in as_completed(futures):
                obj = futures[fut]
                try:
                    fut.result()
                except Exception as exc:
                    errors.append(f"{obj}: {exc}")

        totals = self.store.recalculate_job_totals(job_id)
        elapsed_ms = round((time.monotonic() - started) * 1000.0, 2)
        job = self.store.get_job(job_id)
        existing_ms = float(job.get("execution_ms") or 0.0) if job else 0.0

        if errors:
            self.store.update_job(
                job_id,
                status="Failed",
                finished_at=datetime.now(timezone.utc).isoformat(),
                execution_ms=round(existing_ms + elapsed_ms, 2),
                error_message="; ".join(errors),
            )
            self._log(job_id, "ERROR", f"Sync failed: {'; '.join(errors)}")
        elif pause_ev.is_set() and any(t["status"] == "Paused" for t in (job or {}).get("tasks", [])):
            self.store.update_job(
                job_id,
                status="Paused",
                execution_ms=round(existing_ms + elapsed_ms, 2),
            )
            self._log(
                job_id,
                "INFO",
                f"[CHECKPOINT] Job paused cleanly at rows={totals['total_rows']}",
            )
        else:
            self.store.update_job(
                job_id,
                status="JobComplete",
                finished_at=datetime.now(timezone.utc).isoformat(),
                execution_ms=round(existing_ms + elapsed_ms, 2),
            )
            self._log(
                job_id,
                "INFO",
                f"Sync JobComplete total_rows={totals['total_rows']} retries={totals['retry_count']}",
            )

    def _extract_single_object(
        self, job_id: str, org_id: str, object_name: str, pause_ev: threading.Event
    ) -> None:
        spec: SalesforceObjectSpec = SALESFORCE_OBJECTS[object_name]
        task_start = time.monotonic()
        existing = next(
            (t for t in (self.store.get_job(job_id) or {}).get("tasks", []) if t["object_name"] == object_name),
            {},
        )
        retries = int(existing.get("retry_count") or 0)
        rows_total = int(existing.get("rows_extracted") or 0)
        batch_num = int(existing.get("batch_num") or 0)
        bulk_job_id = existing.get("bulk_job_id")
        start_locator = existing.get("locator")
        date_str = datetime.now(timezone.utc).strftime("%Y-%m-%d")
        minio_prefix = existing.get("minio_prefix") or f"salesforce/{object_name}/{org_id}/{date_str}"

        client = SalesforceBulkClient(
            auth_url=self.settings.sf_auth_url,
            instance_url=self.settings.sf_instance_url,
            api_version=self.settings.sf_api_version,
            client_id=self.settings.sf_client_id,
            client_secret=self.settings.sf_client_secret,
            access_token=self.settings.sf_access_token,
            rate_limit_requests=self.settings.sf_rate_limit_requests,
            rate_limit_window_seconds=self.settings.sf_rate_limit_window_seconds,
            max_retries=self.settings.sf_max_retries,
            retry_backoff_seconds=self.settings.sf_retry_backoff_seconds,
        )

        def on_retry(attempt: int, delay: float, reason: str) -> None:
            nonlocal retries
            retries += 1
            self.store.update_object_task(job_id, object_name, retry_count=retries, last_error=reason)
            self.store.recalculate_job_totals(job_id)
            self._log(job_id, "WARNING", f"Retry #{retries} in {delay}s ({reason})", object_name=object_name)

        try:
            if pause_ev.is_set():
                self.store.update_object_task(job_id, object_name, status="Paused")
                return

            self.store.update_object_task(job_id, object_name, status="InProgress", minio_prefix=minio_prefix)
            if not bulk_job_id:
                created = client.create_query_job(spec.soql, on_retry=on_retry)
                bulk_job_id = created["id"]
                self.store.update_object_task(job_id, object_name, bulk_job_id=bulk_job_id)
                self._log(job_id, "INFO", f"Created Bulk v2 query job {bulk_job_id}", object_name=object_name)

            client.wait_for_query_job(
                bulk_job_id,
                poll_interval=self.settings.sf_poll_interval_seconds,
                should_stop=pause_ev.is_set,
                on_retry=on_retry,
            )
            if pause_ev.is_set():
                self.store.update_object_task(job_id, object_name, status="Paused")
                self._log(job_id, "INFO", f"[CHECKPOINT] Paused before results bulk_job={bulk_job_id}", object_name)
                return

            had_batches = False
            for csv_text, next_locator in client.iter_query_results(
                bulk_job_id,
                max_records=self.settings.sf_batch_size,
                start_locator=start_locator,
                on_retry=on_retry,
            ):
                batch_num += 1
                prefix, batch_rows, _keys = self.minio.write_batch(
                    spec, org_id, date_str, job_id, batch_num, csv_text
                )
                minio_prefix = prefix
                rows_total += batch_rows
                if batch_rows > 0:
                    had_batches = True

                self.store.update_object_task(
                    job_id,
                    object_name,
                    batch_num=batch_num,
                    rows_extracted=rows_total,
                    locator=next_locator,
                    clear_locator=(next_locator is None),
                    minio_prefix=minio_prefix,
                )
                self.store.recalculate_job_totals(job_id)
                self._log(
                    job_id,
                    "INFO",
                    f"[CHECKPOINT] {object_name} saved batch={batch_num} rows={rows_total} locator={next_locator}",
                    object_name=object_name,
                )

                if pause_ev.is_set() and next_locator:
                    self.store.update_object_task(
                        job_id,
                        object_name,
                        status="Paused",
                        duration_ms=round(float(existing.get("duration_ms") or 0) + (time.monotonic() - task_start) * 1000, 2),
                    )
                    self._log(
                        job_id,
                        "WARNING",
                        f"[CHECKPOINT] {object_name} paused at locator={next_locator} rows={rows_total}",
                        object_name=object_name,
                    )
                    return

                if self.settings.sf_batch_delay_seconds > 0:
                    time.sleep(self.settings.sf_batch_delay_seconds)

            if had_batches or rows_total > 0:
                self.clickhouse.ingest_minio_parquet(spec, minio_prefix)

            elapsed_ms = round(float(existing.get("duration_ms") or 0) + (time.monotonic() - task_start) * 1000, 2)
            self.store.update_object_task(
                job_id,
                object_name,
                status="JobComplete",
                duration_ms=elapsed_ms,
                clear_locator=True,
            )
            self._log(
                job_id,
                "INFO",
                f"Completed {object_name}: {rows_total} rows in {elapsed_ms} ms -> ClickHouse {spec.table_name}",
                object_name=object_name,
            )
        except Exception as exc:
            elapsed_ms = round(float(existing.get("duration_ms") or 0) + (time.monotonic() - task_start) * 1000, 2)
            self.store.update_object_task(
                job_id,
                object_name,
                status="Failed",
                duration_ms=elapsed_ms,
                last_error=str(exc),
            )
            self._log(job_id, "ERROR", f"Object extraction failed: {exc}", object_name=object_name)
            raise
        finally:
            client.close()
