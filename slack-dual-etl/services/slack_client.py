"""Slack Web API client with pagination cursor and 429 Retry-After handling."""

import time
from typing import Any, Dict, List, Optional

import httpx


class SlackAPIError(Exception):
    pass


class SlackWebClient:
    def __init__(self, base_url: str, bot_token: str, timeout: float = 15.0, max_retries: int = 4):
        self.base_url = base_url.rstrip("/")
        self.bot_token = bot_token
        self.max_retries = max_retries
        self.client = httpx.Client(
            timeout=timeout,
            headers={"Authorization": f"Bearer {bot_token}"},
        )

    def close(self) -> None:
        self.client.close()

    def _get(self, method_name: str, params: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        url = f"{self.base_url}/{method_name}"
        for attempt in range(self.max_retries + 1):
            resp = self.client.get(url, params=params or {})
            if resp.status_code == 429 and attempt < self.max_retries:
                delay = float(resp.headers.get("Retry-After", "1"))
                time.sleep(delay)
                continue
            if resp.status_code >= 500 and attempt < self.max_retries:
                time.sleep(0.3 * (2 ** attempt))
                continue
            resp.raise_for_status()
            data = resp.json()
            if not data.get("ok"):
                raise SlackAPIError(f"Slack API error at {method_name}: {data.get('error')}")
            return data
        raise SlackAPIError(f"Exhausted retries calling {method_name}")

    def list_channels(self, limit: int = 100) -> List[Dict[str, Any]]:
        channels: List[Dict[str, Any]] = []
        cursor: Optional[str] = None
        while True:
            params: Dict[str, Any] = {"limit": limit, "types": "public_channel,private_channel"}
            if cursor:
                params["cursor"] = cursor
            data = self._get("conversations.list", params)
            channels.extend(data.get("channels", []))
            cursor = (data.get("response_metadata") or {}).get("next_cursor") or None
            if not cursor:
                return channels

    def list_users(self, limit: int = 100) -> List[Dict[str, Any]]:
        users: List[Dict[str, Any]] = []
        cursor: Optional[str] = None
        while True:
            params: Dict[str, Any] = {"limit": limit}
            if cursor:
                params["cursor"] = cursor
            data = self._get("users.list", params)
            users.extend(data.get("members", []))
            cursor = (data.get("response_metadata") or {}).get("next_cursor") or None
            if not cursor:
                return users

    def get_history(
        self,
        channel_id: str,
        cursor: Optional[str] = None,
        oldest: Optional[str] = None,
        limit: int = 25,
    ) -> Dict[str, Any]:
        params: Dict[str, Any] = {"channel": channel_id, "limit": limit}
        if cursor:
            params["cursor"] = cursor
        if oldest:
            params["oldest"] = oldest
        return self._get("conversations.history", params)

    def get_replies(self, channel_id: str, thread_ts: str, limit: int = 100) -> List[Dict[str, Any]]:
        replies: List[Dict[str, Any]] = []
        cursor: Optional[str] = None
        while True:
            params: Dict[str, Any] = {"channel": channel_id, "ts": thread_ts, "limit": limit}
            if cursor:
                params["cursor"] = cursor
            data = self._get("conversations.replies", params)
            msgs = data.get("messages", [])
            # First message in conversations.replies is the parent message
            replies.extend([m for m in msgs if m.get("ts") != thread_ts])
            cursor = (data.get("response_metadata") or {}).get("next_cursor") or None
            if not cursor:
                return replies
