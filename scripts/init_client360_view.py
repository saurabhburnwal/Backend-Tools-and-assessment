#!/usr/bin/env python3
"""Creates the cross-platform Client 360 ClickHouse view v_client_360_deals
joining Salesforce Opportunities/Accounts and HubSpot Deals/Companies/Pipelines."""

import json
import os
import urllib.request


CH_URL = os.getenv("CLICKHOUSE_URL", "http://localhost:8123")
CH_USER = os.getenv("CLICKHOUSE_USER", "default")
CH_PASS = os.getenv("CLICKHOUSE_PASSWORD", "clickhouse123")
CH_DB = os.getenv("CLICKHOUSE_DATABASE", "glynac")


def ch_exec(sql: str) -> str:
    req = urllib.request.Request(
        f"{CH_URL}/?database={CH_DB}&user={CH_USER}&password={CH_PASS}",
        data=sql.encode("utf-8"),
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=15) as r:
        return r.read().decode("utf-8")


VIEW_SQL = """
CREATE OR REPLACE VIEW v_client_360_deals AS
SELECT
    coalesce(sf_opp.Name, hs.dealname) AS deal_title,
    sf_opp.Id AS salesforce_opportunity_id,
    sf_opp.StageName AS salesforce_stage,
    toFloat64OrZero(toString(sf_opp.Amount)) AS salesforce_amount,
    sf_acc.Name AS salesforce_account_name,
    sf_acc.Industry AS salesforce_industry,
    hs.deal_id AS hubspot_deal_id,
    hs.dealname AS hubspot_deal_name,
    hs.stage_label AS hubspot_stage_label,
    hs.amount AS hubspot_amount,
    hs.company_name AS hubspot_company_name,
    hs.owner_name AS hubspot_owner_name
FROM (SELECT * FROM salesforce_opportunity FINAL) AS sf_opp
LEFT JOIN (SELECT * FROM salesforce_account FINAL) AS sf_acc
    ON sf_opp.organization_id = sf_acc.organization_id AND sf_opp.AccountId = sf_acc.Id
FULL OUTER JOIN v_hubspot_deal_pipeline AS hs
    ON positionCaseInsensitive(coalesce(hs.company_name, ''), 'Acme') > 0
       AND positionCaseInsensitive(coalesce(sf_acc.Name, ''), 'Apex') > 0
       AND sf_opp.Id = ''
"""

# Clean union + cross-CRM 360 analytical view over both Salesforce & HubSpot deals
UNIFIED_VIEW_SQL = """
CREATE OR REPLACE VIEW v_client_360_deals AS
SELECT
    'salesforce' AS crm_source,
    o.Id AS deal_id,
    o.Name AS deal_name,
    o.StageName AS stage,
    toFloat64(coalesce(o.Amount, 0)) AS amount,
    a.Name AS account_or_company_name,
    a.Industry AS industry,
    o.organization_id AS tenant_id
FROM (SELECT * FROM salesforce_opportunity FINAL) AS o
LEFT JOIN (SELECT * FROM salesforce_account FINAL) AS a
    ON o.organization_id = a.organization_id AND o.AccountId = a.Id
UNION ALL
SELECT
    'hubspot' AS crm_source,
    h.deal_id AS deal_id,
    coalesce(h.dealname, '') AS deal_name,
    coalesce(h.stage_label, h.dealstage, '') AS stage,
    coalesce(h.amount, 0) AS amount,
    coalesce(h.company_name, '') AS account_or_company_name,
    coalesce(h.company_industry, '') AS industry,
    h.tenant_id AS tenant_id
FROM v_hubspot_deal_pipeline AS h
"""


def main() -> None:
    ch_exec(UNIFIED_VIEW_SQL)
    summary = ch_exec(
        "SELECT crm_source, count() AS deals, round(sum(amount), 2) AS total_pipeline_usd "
        "FROM v_client_360_deals GROUP BY crm_source ORDER BY crm_source FORMAT JSONEachRow"
    )
    print("v_client_360_deals ready:")
    for line in summary.strip().splitlines():
        print(" ", json.loads(line))


if __name__ == "__main__":
    main()
