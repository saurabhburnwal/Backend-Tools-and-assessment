"""Unit tests for Slack dual-mode extraction, state checkpoints, and mock Web API."""

import tempfile
import unittest
from datetime import datetime, timezone

import httpx
from fastapi.testclient import TestClient

from mock.slack_mock import app as mock_app
from services.historical_engine import extract_message_artifacts
from services.slack_client import SlackWebClient
from services.state_store import SlackStateStore


class SlackDualModeTests(unittest.TestCase):
    def setUp(self):
        self.tc = TestClient(mock_app)
        tc = self.tc

        def _dispatch(req: httpx.Request) -> httpx.Response:
            r = tc.request(req.method, req.url.raw_path.decode(), headers=dict(req.headers), content=req.content)
            return httpx.Response(status_code=r.status_code, headers=r.headers, content=r.content)

        self.client = SlackWebClient("http://mock/api", "xoxb-test")
        self.client.client.close()
        self.client.client = httpx.Client(transport=httpx.MockTransport(_dispatch))

    def tearDown(self):
        self.client.close()
        self.tc.close()

    def test_channels_users_and_cursor_pagination(self):
        channels = self.client.list_channels()
        users = self.client.list_users()
        self.assertEqual(len(channels), 4)
        self.assertEqual(len(users), 4)

        page1 = self.client.get_history("C1234", limit=15)
        self.assertEqual(len(page1["messages"]), 15)
        nxt = page1["response_metadata"]["next_cursor"]
        self.assertTrue(nxt)
        page2 = self.client.get_history("C1234", cursor=nxt, limit=15)
        self.assertEqual(len(page2["messages"]), 15)

    def test_extract_artifacts_threads_files_reactions(self):
        msg = {
            "ts": "1740000150.000010",
            "user": "U001",
            "text": "Quarterly filing attached",
            "reply_count": 2,
            "files": [{"id": "F01", "name": "q4.pdf", "mimetype": "application/pdf", "size": 2048}],
            "reactions": [{"name": "white_check_mark", "users": ["U001", "U002"]}],
        }
        mr, tr, fr, rr = extract_message_artifacts("C1234", msg, "realtime", datetime.now(timezone.utc))
        self.assertEqual(mr["channel_id"], "C1234")
        self.assertEqual(mr["source_mode"], "realtime")
        self.assertEqual(len(fr), 1)
        self.assertEqual(len(rr), 2)
        self.assertEqual(len(tr), 0)  # client not passed

    def test_state_store_checkpoint_high_water_mark(self):
        with tempfile.NamedTemporaryFile(suffix=".db") as f:
            store = SlackStateStore(f.name)
            cp = store.save_checkpoint(
                "historical", "C1234", channel_name="wealth-advisory",
                last_ts="1740000000", next_cursor="25", batch_num=1, records_processed=25, status="paused"
            )
            self.assertEqual(cp["last_ts"], "1740000000")
            self.assertEqual(cp["next_cursor"], "25")
            self.assertEqual(store.get_mode_status("historical")["records_total"], 25)


if __name__ == "__main__":
    unittest.main(verbosity=2)
