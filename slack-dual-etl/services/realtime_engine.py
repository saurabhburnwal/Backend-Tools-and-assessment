"""Mode 2: Real-time Slack WebSocket + Events API streaming engine with <1s flush and pause/resume."""

import asyncio
from datetime import datetime, timezone
import json
import logging
import threading
import time
from typing import Any, Dict, List, Optional

import websockets

from config import Settings
from services.clickhouse_service import SlackClickHouseService
from services.historical_engine import extract_message_artifacts
from services.minio_service import SlackMinIOService
from services.slack_client import SlackWebClient
from services.state_store import SlackStateStore

logger = logging.getLogger(__name__)


class RealtimeStreamingEngine:
    """Streams live Slack events via WebSocket and HTTP webhook into MinIO Parquet and ClickHouse."""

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
        self._active = threading.Event()
        self._paused = threading.Event()
        self._wake = threading.Event()
        self._buf_lock = threading.Lock()
        self._msg_buffer: List[Dict[str, Any]] = []
        self._thread_buffer: List[Dict[str, Any]] = []
        self._file_buffer: List[Dict[str, Any]] = []
        self._reaction_buffer: List[Dict[str, Any]] = []
        self._ws_thread: Optional[threading.Thread] = None
        self._flush_thread: Optional[threading.Thread] = None
        self._batch_seq = 0

    def _log(self, message: str, channel_id: Optional[str] = None) -> None:
        self.store.add_log("realtime", message, channel_id=channel_id)
        logger.info("[realtime] %s", message)

    def start(self) -> Dict[str, Any]:
        if self._active.is_set() and not self._paused.is_set():
            return self.store.get_mode_status("realtime")
        self._paused.clear()
        self._active.set()
        self.store.set_mode_status("realtime", "running")
        self.store.set_channels_status("realtime", "running")
        self._log("Real-time WebSocket/Events streaming engine started")

        if not self._ws_thread or not self._ws_thread.is_alive():
            self._ws_thread = threading.Thread(target=self._run_ws_loop, daemon=True)
            self._ws_thread.start()
        if not self._flush_thread or not self._flush_thread.is_alive():
            self._flush_thread = threading.Thread(target=self._run_flush_loop, daemon=True)
            self._flush_thread.start()
        return self.store.get_mode_status("realtime")

    def pause(self) -> Dict[str, Any]:
        self._paused.set()
        self.flush_now()
        self.store.set_mode_status("realtime", "paused")
        self.store.set_channels_status("realtime", "paused")
        self._log("[CHECKPOINT] Real-time streaming paused; high-water marks preserved")
        return self.store.get_mode_status("realtime")

    def resume(self) -> Dict[str, Any]:
        self._paused.clear()
        self._active.set()
        self.store.set_mode_status("realtime", "running")
        self.store.set_channels_status("realtime", "running")
        self._log("[CHECKPOINT] Resuming real-time stream; replaying missed events since high-water mark")
        self._catch_up_missed_events()
        if not self._ws_thread or not self._ws_thread.is_alive():
            self._ws_thread = threading.Thread(target=self._run_ws_loop, daemon=True)
            self._ws_thread.start()
        return self.store.get_mode_status("realtime")

    def _catch_up_missed_events(self) -> None:
        """Replay messages newer than saved realtime last_ts for each channel after pause."""
        state = self.store.get_mode_status("realtime")
        client = SlackWebClient(self.settings.slack_api_base_url, self.settings.slack_bot_token)
        try:
            for cp in state.get("channels", []):
                cid = cp["channel_id"]
                last_ts = cp.get("last_ts")
                if not last_ts:
                    continue
                data = client.get_history(cid, oldest=last_ts, limit=100)
                for m in data.get("messages") or []:
                    if float(m.get("ts", "0")) > float(last_ts):
                        self.ingest_event({"type": "message", "channel": cid, **m}, force=True)
            self.flush_now()
        except Exception as exc:
            self._log(f"Catch-up replay error: {exc}")
        finally:
            client.close()

    def ingest_event(self, event: Dict[str, Any], force: bool = False) -> bool:
        if not force and (not self._active.is_set() or self._paused.is_set()):
            return False
        etype = event.get("type", "message")
        now = datetime.now(timezone.utc)
        cid = event.get("channel") or (event.get("item") or {}).get("channel") or "C_GENERAL"

        if etype == "message":
            mr, tr, fr, rr = extract_message_artifacts(cid, event, "realtime", now)
            with self._buf_lock:
                self._msg_buffer.append(mr)
                self._thread_buffer.extend(tr)
                self._file_buffer.extend(fr)
                self._reaction_buffer.extend(rr)
            self._wake.set()
            return True
        if etype == "reaction_added":
            item = event.get("item") or {}
            with self._buf_lock:
                self._reaction_buffer.append(
                    {
                        "channel_id": cid,
                        "message_ts": str(item.get("ts") or event.get("event_ts") or ""),
                        "reaction_name": event.get("reaction") or "thumbsup",
                        "user_id": event.get("user") or "U001",
                        "source_mode": "realtime",
                        "_ingested_at": now,
                    }
                )
            return True
        if etype == "file_shared":
            f = event.get("file") or {}
            with self._buf_lock:
                self._file_buffer.append(
                    {
                        "channel_id": cid,
                        "file_id": str(f.get("id") or event.get("file_id") or ""),
                        "message_ts": str(event.get("event_ts") or ""),
                        "user_id": event.get("user_id") or "U001",
                        "filename": f.get("name") or "shared_file.pdf",
                        "mimetype": f.get("mimetype") or "application/pdf",
                        "size_bytes": int(f.get("size") or 0),
                        "_ingested_at": now,
                    }
                )
            return True
        return False

    def flush_now(self) -> int:
        with self._buf_lock:
            msgs = self._msg_buffer[:]
            threads = self._thread_buffer[:]
            files = self._file_buffer[:]
            reactions = self._reaction_buffer[:]
            self._msg_buffer.clear()
            self._thread_buffer.clear()
            self._file_buffer.clear()
            self._reaction_buffer.clear()

        if not (msgs or threads or files or reactions):
            return 0

        self.clickhouse.ensure_schema()
        self._batch_seq += 1
        seq = self._batch_seq
        written = 0

        # Group messages by (channel_id, processing_date)
        grouped: Dict[tuple, List[Dict[str, Any]]] = {}
        for m in msgs:
            grouped.setdefault((m["channel_id"], m["processing_date"]), []).append(m)

        for (cid, pdate), rows in grouped.items():
            key = f"slack/realtime/channel_id={cid}/date={pdate}/rt_{seq:06d}.parquet"
            self.minio.write_parquet_rows("messages", key, rows)
            self.clickhouse.ingest_parquet_key("slack_messages", key)
            written += len(rows)

            max_ts = max(r["message_ts"] for r in rows)
            cp = self.store.get_checkpoint("realtime", cid)
            prev_recs = int(cp.get("records_processed") or 0) if cp else 0
            prev_ts = cp.get("last_ts") if cp else None
            eff_ts = max_ts if (not prev_ts or float(max_ts) > float(prev_ts)) else prev_ts
            self.store.save_checkpoint(
                "realtime",
                cid,
                last_ts=eff_ts,
                batch_num=seq,
                records_processed=prev_recs + len(rows),
                status="paused" if self._paused.is_set() else "running",
            )
            self._log(f"[CHECKPOINT] Channel {cid} saved at ts={eff_ts}", channel_id=cid)

        if files:
            pdate = datetime.now(timezone.utc).strftime("%Y-%m-%d")
            cid = files[0]["channel_id"]
            fkey = f"slack/realtime/files/channel_id={cid}/date={pdate}/rt_{seq:06d}.parquet"
            self.minio.write_parquet_rows("files", fkey, files)
            self.clickhouse.ingest_parquet_key("slack_file_meta", fkey)

        if reactions:
            pdate = datetime.now(timezone.utc).strftime("%Y-%m-%d")
            cid = reactions[0]["channel_id"]
            rkey = f"slack/realtime/reactions/channel_id={cid}/date={pdate}/rt_{seq:06d}.parquet"
            self.minio.write_parquet_rows("reactions", rkey, reactions)
            self.clickhouse.ingest_parquet_key("slack_reactions", rkey)

        return written

    def _run_flush_loop(self) -> None:
        while True:
            self._wake.wait(timeout=self.settings.slack_realtime_flush_seconds)
            self._wake.clear()
            if self._active.is_set() and not self._paused.is_set():
                try:
                    self.flush_now()
                except Exception as exc:
                    self._log(f"Realtime flush error: {exc}")

    def _run_ws_loop(self) -> None:
        asyncio.run(self._ws_consumer())

    async def _ws_consumer(self) -> None:
        while True:
            if not self._active.is_set():
                await asyncio.sleep(0.5)
                continue
            try:
                async with websockets.connect(self.settings.slack_ws_url) as ws:
                    self._log(f"Connected to Slack WebSocket stream: {self.settings.slack_ws_url}")
                    async for raw in ws:
                        if self._paused.is_set() or not self._active.is_set():
                            continue
                        payload = json.loads(raw)
                        event = payload.get("event", payload)
                        self.ingest_event(event)
            except Exception as exc:
                self._log(f"WebSocket reconnecting ({exc})")
                await asyncio.sleep(1.0)
