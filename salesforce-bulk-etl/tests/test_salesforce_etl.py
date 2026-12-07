"""Unit tests for Salesforce Bulk API v2 client, rate-limit backoff, 10 object schemas, and state store."""

import tempfile
import unittest
from datetime import datetime, timezone

import httpx
from fastapi.testclient import TestClient

from mock.salesforce_mock import MOCK_STATE, app as mock_app
from services.minio_service import MinIOService
from services.object_schemas import DEFAULT_OBJECT_LIST, SALESFORCE_OBJECTS
from services.salesforce_client import SalesforceBulkClient
from services.state_store import StateStore


class SalesforceBulkTests(unittest.TestCase):
    def setUp(self):
        self._saved_rate = MOCK_STATE["rate_limit_every"]
        self._saved_recs = MOCK_STATE["records_per_object"]
        self._saved_polls = MOCK_STATE["poll_delay_calls"]
        MOCK_STATE["rate_limit_every"] = 0
        MOCK_STATE["records_per_object"] = 35
        MOCK_STATE["poll_delay_calls"] = 1
        MOCK_STATE["request_counter"] = 0

        self._tc = TestClient(mock_app)
        tc = self._tc

        def _dispatch(req: httpx.Request) -> httpx.Response:
            r = tc.request(req.method, req.url.raw_path.decode(), headers=dict(req.headers), content=req.content)
            return httpx.Response(status_code=r.status_code, headers=r.headers, content=r.content)

        self.client = SalesforceBulkClient(
            auth_url="http://mock/services/oauth2/token",
            instance_url="http://mock",
            retry_backoff_seconds=0.05,
            max_retries=5,
            transport=httpx.MockTransport(_dispatch),
        )

    def tearDown(self):
        self.client.close()
        self._tc.close()
        MOCK_STATE["rate_limit_every"] = self._saved_rate
        MOCK_STATE["records_per_object"] = self._saved_recs
        MOCK_STATE["poll_delay_calls"] = self._saved_polls

    def test_ten_objects_defined_with_arrow_schemas(self):
        self.assertGreaterEqual(len(DEFAULT_OBJECT_LIST), 10)
        for obj in DEFAULT_OBJECT_LIST:
            spec = SALESFORCE_OBJECTS[obj]
            schema = spec.arrow_schema()
            self.assertIn("Id", schema.names)
            self.assertIn("organization_id", schema.names)
            self.assertIn("created_date", schema.names)

    def test_bulk_v2_query_pagination_and_429_retry(self):
        MOCK_STATE["rate_limit_every"] = 3
        retries = []
        job = self.client.create_query_job(
            SALESFORCE_OBJECTS["Account"].soql,
            on_retry=lambda a, d, r: retries.append((a, r)),
        )
        done = self.client.wait_for_query_job(
            job["id"], poll_interval=0.01, on_retry=lambda a, d, r: retries.append((a, r))
        )
        self.assertEqual(done["state"], "JobComplete")

        pages = list(
            self.client.iter_query_results(
                job["id"], max_records=10, on_retry=lambda a, d, r: retries.append((a, r))
            )
        )
        self.assertEqual(len(pages), 4)  # 35 rows / 10 per page
        self.assertGreaterEqual(len(retries), 1)

        minio = MinIOService("http://localhost:9000", "k", "s", "b")
        table = minio.csv_to_arrow_table(
            pages[0][0],
            SALESFORCE_OBJECTS["Account"],
            "org_test",
            "job_1",
            1,
            datetime.now(timezone.utc),
        )
        self.assertEqual(table.num_rows, 10)
        self.assertEqual(table.column("organization_id")[0].as_py(), "org_test")

    def test_bulk_v2_ingest_flow(self):
        job = self.client.create_ingest_job("Account")
        self.assertEqual(job["state"], "Open")
        self.client.upload_ingest_batch(job["id"], b"Id,Name\n001,Acme\n002,Globex\n")
        closed = self.client.close_ingest_job(job["id"])
        self.assertEqual(closed["state"], "JobComplete")
        self.assertEqual(closed["numberRecordsProcessed"], 2)

    def test_state_store_checkpoint_and_logs(self):
        with tempfile.NamedTemporaryFile(suffix=".db") as f:
            store = StateStore(f.name)
            store.create_job("j1", "org1", ["Account", "Contact"])
            store.update_object_task("j1", "Account", status="Paused", locator="50", batch_num=2, rows_extracted=50)
            store.add_log("j1", "INFO", "[CHECKPOINT] Account paused", object_name="Account")
            job = store.get_job("j1")
            self.assertEqual(job["tasks"][0]["locator"], "50")
            self.assertEqual(len(store.get_logs("j1")), 1)


if __name__ == "__main__":
    unittest.main(verbosity=2)
