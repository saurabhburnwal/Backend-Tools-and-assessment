#!/usr/bin/env python3
"""Unified end-to-end verification across all 3 Glynac Ingestion Platform services:
- Task 1 (BE-1): Salesforce Bulk API v2 (10+ objects -> MinIO -> ClickHouse)
- Task 2 (BE-2): HubSpot dlt Lakehouse (8 resources -> MinIO Parquet -> ClickHouse views + kill -9)
- Task 3 (BE-3): Slack Dual-Mode (Historical + <1s Real-time WebSocket -> MinIO -> ClickHouse + kill -9)
- Cross-Platform Client 360 ClickHouse view: v_client_360_deals
"""

import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def run_step(title, cmd):
    print(f"\n=== {title} ===", flush=True)
    res = subprocess.run(cmd, cwd=str(ROOT), check=False)
    if res.returncode != 0:
        sys.exit(f"FAILED: {title} (exit={res.returncode})")


def main():
    run_step("1. Salesforce Bulk API v2 E2E (BE-1)", [sys.executable, "salesforce-bulk-etl/scripts/e2e_test.py", "http://localhost:5100"])
    run_step("2. HubSpot dlt Parquet + ClickHouse + kill -9 E2E (BE-2)", [sys.executable, "hubspot-deals-etl/scripts/e2e_be2_test.py", "http://localhost:5200"])
    run_step("3. Slack Dual-Mode + Realtime + kill -9 E2E (BE-3)", [sys.executable, "slack-dual-etl/scripts/e2e_test.py", "http://localhost:5300"])
    run_step("4. Cross-Platform Client 360 View (v_client_360_deals)", [sys.executable, "scripts/init_client360_view.py"])
    print("\nALL 3 PLATFORM SERVICES + CLIENT 360 VIEW VERIFIED END-TO-END")


if __name__ == "__main__":
    main()
