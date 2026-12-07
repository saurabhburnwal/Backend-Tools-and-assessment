"""Mode 1: Parallel multi-channel Slack Historical Backfill Engine with crash recovery."""

from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
import logging
import threading
import time
from typing import Any, Callable, Dict, List, Optional

from config import Settings
from services.clickhouse_service import SlackClickHouseService
from services.minio_service import SlackMinIOService
from services.slack_client import SlackWebClient
from services.state_store import SlackStateStore

logger = logging.getLogger(__name__)


def ts_to_datetime(ts_str: str) -> datetime:
    try:
        return datetime.fromtimestamp(float(ts_str), tz=timezone.utc)
    except Exception:
        return datetime.now(timezone.utc)


def extract_message_artifacts(
    channel_id: str,
    msg: Dict[str, Any],
    source_mode: str,
    ingested_at: datetime,
    client: Optional[SlackWebClient] = None,
):
    msg_ts = str(msg.get("ts", ""))
    ev_dt = ts_to_datetime(msg_ts)
    proc_date = ev_dt.strftime("%Y-%m-%d")
    user_id = msg.get("user") or msg.get("bot_id") or "unknown"

    msg_row = {
        "channel_id": channel_id,
        "message_ts": msg_ts,
        "user_id": user_id,
        "text": msg.get("text") or "",
        "thread_ts": msg.get("thread_ts"),
        "reply_count": int(msg.get("reply_count") or 0),
        "source_mode": source_mode,
        "processing_date": proc_date,
        "event_time": ev_dt,
        "_ingested_at": ingested_at,
    }

    thread_rows: List[Dict[str, Any]] = []
    if client and int(msg.get("reply_count") or 0) > 0:
        for rep in client.get_replies(channel_id, msg_ts):
            thread_rows.append(
                {
                    "channel_id": channel_id,
                    "thread_ts": msg_ts,
                    "reply_ts": str(rep.get("ts", "")),
                    "user_id": rep.get("user") or "unknown",
                    "text": rep.get("text") or "",
                    "source_mode": source_mode,
                    "_ingested_at": ingested_at,
                }
            )

    file_rows: List[Dict[str, Any]] = []
    for f in msg.get("files") or []:
        file_rows.append(
            {
                "channel_id": channel_id,
                "file_id": str(f.get("id", "")),
                "message_ts": msg_ts,
                "user_id": user_id,
                "filename": f.get("name") or "unnamed",
                "mimetype": f.get("mimetype") or "application/octet-stream",
                "size_bytes": int(f.get("size") or 0),
                "_ingested_at": ingested_at,
            }
        )

    reaction_rows: List[Dict[str, Any]] = []
    for rx in msg.get("reactions") or []:
        rname = rx.get("name") or "thumbsup"
        for uid in rx.get("users") or []:
            reaction_rows.append(
                {
                    "channel_id": channel_id,
                    "message_ts": msg_ts,
                    "reaction_name": rname,
                    "user_id": uid,
                    "source_mode": source_mode,
                    "_ingested_at": ingested_at,
                }
            )

    return msg_row, thread_rows, file_rows, reaction_rows


class HistoricalBackfillEngine:
    """Fetches channels, users, messages, threads, files, and reactions concurrently."""

    def __init__(
        self,
        settings: Settings,
        store: SlackStateStore,
        minio: SlackMinIOService,
        clickhouse: SlackClickHouseService,
    ):
        self.settings = settings
        self.store = store
        self.minio = minio
        self.clickhouse = clickhouse
        self._state_lock = threading.Lock()
        self._pause_event = threading.Event()
        self._active_future = None
        self._running_lock = threading.Lock()
        self._executor = ThreadPoolExecutor(max_workers=2)

    def _log(self, message: str, channel_id: Optional[str] = None) -> None:
        self.store.add_log("historical", message, channel_id=channel_id)
        logger.info("[historical] %s", message)

    def _wait_active(self) -> None:
        with self._state_lock:
            fut = self._active_future
        if fut:
            try:
                fut.result(timeout=30)
            except Exception:
                pass

    def start(self, reset: bool = False) -> Dict[str, Any]:
        with self._state_lock:
            self._pause_event.set()
        self._wait_active()
        if reset:
            self.store.reset_mode("historical")
        pause_ev = threading.Event()
        with self._state_lock:
            self._pause_event = pause_ev
            self.store.set_mode_status("historical", "running")
            self._log("Historical backfill started (parallel channels)")
            self._active_future = self._executor.submit(self.run_blocking, pause_ev)
        return self.store.get_mode_status("historical")

    def pause(self) -> Dict[str, Any]:
        with self._state_lock:
            self._pause_event.set()
            fut = self._active_future
        self._log("[CHECKPOINT] Pause requested for historical backfill")
        if fut:
            try:
                fut.result(timeout=20)
            except Exception:
                pass
        else:
            st = self.store.get_mode_status("historical")
            if st.get("status") == "running":
                self.store.set_mode_status("historical", "paused")
        return self.store.get_mode_status("historical")

    def resume(self) -> Dict[str, Any]:
        self._wait_active()
        pause_ev = threading.Event()
        with self._state_lock:
            self._pause_event = pause_ev
            self.store.set_mode_status("historical", "running")
            self._log("[CHECKPOINT] Resuming historical backfill from channel checkpoints")
            self._active_future = self._executor.submit(self.run_blocking, pause_ev)
        return self.store.get_mode_status("historical")

    def _is_paused(self, pause_ev: Optional[threading.Event] = None) -> bool:
        ev = pause_ev or self._pause_event
        if ev.is_set():
            return True
        st = self.store.get_mode_status("historical")
        return st.get("status") == "paused"

    def run_blocking(self, pause_ev: Optional[threading.Event] = None) -> Dict[str, Any]:
        ev = pause_ev or self._pause_event
        with self._running_lock:
            self.clickhouse.ensure_schema()
            client = SlackWebClient(self.settings.slack_api_base_url, self.settings.slack_bot_token)
            try:
                now = datetime.now(timezone.utc)
                channels = client.list_channels()
                users = client.list_users()

                ch_rows = [
                    {
                        "channel_id": c["id"],
                        "name": c.get("name") or c["id"],
                        "is_private": bool(c.get("is_private", False)),
                        "topic": (c.get("topic") or {}).get("value"),
                        "purpose": (c.get("purpose") or {}).get("value"),
                        "num_members": int(c.get("num_members") or 0),
                        "_ingested_at": now,
                    }
                    for c in channels
                ]
                if ch_rows:
                    key = self.minio.write_parquet_rows("channels", "slack/historical/channels/channels.parquet", ch_rows)
                    self.clickhouse.ingest_parquet_key("slack_channels", key)

                u_rows = [
                    {
                        "user_id": u["id"],
                        "username": u.get("name") or u["id"],
                        "real_name": u.get("real_name") or (u.get("profile") or {}).get("real_name") or u["id"],
                        "email": (u.get("profile") or {}).get("email"),
                        "role": (u.get("profile") or {}).get("title"),
                        "is_bot": bool(u.get("is_bot", False)),
                        "_ingested_at": now,
                    }
                    for u in users
                ]
                if u_rows:
                    key = self.minio.write_parquet_rows("users", "slack/historical/users/users.parquet", u_rows)
                    self.clickhouse.ingest_parquet_key("slack_users", key)

                self._log(f"Loaded workspace metadata: {len(ch_rows)} channels, {len(u_rows)} users")

                errors: List[str] = []
                with ThreadPoolExecutor(max_workers=self.settings.slack_max_workers) as pool:
                    futures = {
                        pool.submit(self._backfill_channel, ch, ev): ch["id"]
                        for ch in channels
                    }
                    for fut in as_completed(futures):
                        cid = futures[fut]
                        try:
                            fut.result()
                        except Exception as exc:
                            errors.append(f"{cid}: {exc}")

                if errors:
                    self.store.set_mode_status("historical", "failed", "; ".join(errors))
                elif self._is_paused(ev):
                    self.store.set_mode_status("historical", "paused")
                else:
                    self.store.set_mode_status("historical", "completed")
                    self._log("Historical backfill completed across all channels")
            except Exception as exc:
                self.store.set_mode_status("historical", "failed", str(exc))
                self._log(f"Historical backfill failed: {exc}")
                raise
            finally:
                client.close()
            return self.store.get_mode_status("historical")

    def _backfill_channel(self, channel: Dict[str, Any], pause_ev: Optional[threading.Event] = None) -> None:
        ev = pause_ev or self._pause_event
        cid = channel["id"]
        cname = channel.get("name") or cid
        cp = self.store.get_checkpoint("historical", cid)
        if cp and cp.get("status") == "completed":
            return

        cursor = cp.get("next_cursor") if cp else None
        batch_num = int(cp.get("batch_num") or 0) if cp else 0
        total_records = int(cp.get("records_processed") or 0) if cp else 0
        last_ts = cp.get("last_ts") if cp else None

        client = SlackWebClient(self.settings.slack_api_base_url, self.settings.slack_bot_token)
        try:
            while True:
                if self._is_paused(ev):
                    self.store.save_checkpoint(
                        "historical",
                        cid,
                        channel_name=cname,
                        last_ts=last_ts,
                        next_cursor=cursor,
                        batch_num=batch_num,
                        records_processed=total_records,
                        status="paused",
                    )
                    self._log(f"[CHECKPOINT] Channel {cid} paused at ts={last_ts or '0'}", channel_id=cid)
                    return

                data = client.get_history(cid, cursor=cursor, limit=self.settings.slack_page_size)
                msgs = data.get("messages") or []
                next_cursor = (data.get("response_metadata") or {}).get("next_cursor") or None
                ingested_at = datetime.now(timezone.utc)

                if msgs:
                    batch_num += 1
                    msg_rows: List[Dict[str, Any]] = []
                    thread_rows: List[Dict[str, Any]] = []
                    file_rows: List[Dict[str, Any]] = []
                    reaction_rows: List[Dict[str, Any]] = []

                    for m in msgs:
                        mr, tr, fr, rr = extract_message_artifacts(cid, m, "historical", ingested_at, client=client)
                        msg_rows.append(mr)
                        thread_rows.extend(tr)
                        file_rows.extend(fr)
                        reaction_rows.extend(rr)

                    proc_date = msg_rows[0]["processing_date"]
                    msg_key = f"slack/historical/channel_id={cid}/date={proc_date}/batch_{batch_num:04d}.parquet"
                    self.minio.write_parquet_rows("messages", msg_key, msg_rows)
                    self.clickhouse.ingest_parquet_key("slack_messages", msg_key)

                    if thread_rows:
                        t_key = f"slack/historical/threads/channel_id={cid}/date={proc_date}/batch_{batch_num:04d}.parquet"
                        self.minio.write_parquet_rows("threads", t_key, thread_rows)
                        self.clickhouse.ingest_parquet_key("slack_thread_replies", t_key)

                    if file_rows:
                        f_key = f"slack/historical/files/channel_id={cid}/date={proc_date}/batch_{batch_num:04d}.parquet"
                        self.minio.write_parquet_rows("files", f_key, file_rows)
                        self.clickhouse.ingest_parquet_key("slack_file_meta", f_key)

                    if reaction_rows:
                        r_key = f"slack/historical/reactions/channel_id={cid}/date={proc_date}/batch_{batch_num:04d}.parquet"
                        self.minio.write_parquet_rows("reactions", r_key, reaction_rows)
                        self.clickhouse.ingest_parquet_key("slack_reactions", r_key)

                    total_records += len(msg_rows)
                    page_max_ts = max(r["message_ts"] for r in msg_rows)
                    if not last_ts or float(page_max_ts) > float(last_ts):
                        last_ts = page_max_ts

                status = "completed" if not next_cursor else "running"
                self.store.save_checkpoint(
                    "historical",
                    cid,
                    channel_name=cname,
                    last_ts=last_ts,
                    next_cursor=next_cursor,
                    clear_cursor=(next_cursor is None),
                    batch_num=batch_num,
                    records_processed=total_records,
                    status=status,
                )
                self._log(
                    f"[CHECKPOINT] Channel {cid} saved at ts={last_ts or '0'} (batch={batch_num}, rows={total_records})",
                    channel_id=cid,
                )

                if not next_cursor:
                    return
                cursor = next_cursor
                if self.settings.slack_page_delay_seconds > 0:
                    time.sleep(self.settings.slack_page_delay_seconds)
        finally:
            client.close()
