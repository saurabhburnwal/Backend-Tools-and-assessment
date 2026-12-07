"""Declarative schema definitions for 10+ Salesforce Bulk API v2 objects.

Maps Salesforce object fields to PyArrow Parquet schemas and ClickHouse
ReplacingMergeTree table DDL with organization_id partitioning.
"""

from dataclasses import dataclass
from typing import Dict, List, Tuple
import pyarrow as pa


@dataclass(frozen=True)
class FieldSpec:
    name: str
    arrow_type: pa.DataType
    ch_type: str


@dataclass(frozen=True)
class SalesforceObjectSpec:
    object_name: str
    table_name: str
    fields: Tuple[FieldSpec, ...]

    @property
    def soql(self) -> str:
        cols = ", ".join(f.name for f in self.fields)
        return f"SELECT {cols} FROM {self.object_name}"

    def arrow_schema(self) -> pa.Schema:
        pa_fields = [pa.field(f.name, f.arrow_type, nullable=(f.name != "Id")) for f in self.fields]
        pa_fields.extend([
            pa.field("organization_id", pa.string(), nullable=False),
            pa.field("created_date", pa.date32(), nullable=False),
            pa.field("_job_id", pa.string(), nullable=False),
            pa.field("_batch_number", pa.int64(), nullable=False),
            pa.field("_extracted_at", pa.timestamp("ms", tz="UTC"), nullable=False),
        ])
        return pa.schema(pa_fields)


STR = (pa.string(), "String")
DEC = (pa.float64(), "Decimal(18, 2)")
INT = (pa.int64(), "Int64")
BOOL = (pa.bool_(), "Bool")
TS = (pa.timestamp("ms", tz="UTC"), "DateTime64(3, 'UTC')")
DT = (pa.date32(), "Date")


def _f(name: str, spec: Tuple[pa.DataType, str]) -> FieldSpec:
    return FieldSpec(name=name, arrow_type=spec[0], ch_type=spec[1])


SALESFORCE_OBJECTS: Dict[str, SalesforceObjectSpec] = {
    "Account": SalesforceObjectSpec(
        object_name="Account",
        table_name="salesforce_account",
        fields=(
            _f("Id", STR),
            _f("Name", STR),
            _f("Type", STR),
            _f("Industry", STR),
            _f("AnnualRevenue", DEC),
            _f("NumberOfEmployees", INT),
            _f("BillingCountry", STR),
            _f("Rating", STR),
            _f("CreatedDate", TS),
            _f("LastModifiedDate", TS),
        ),
    ),
    "Contact": SalesforceObjectSpec(
        object_name="Contact",
        table_name="salesforce_contact",
        fields=(
            _f("Id", STR),
            _f("AccountId", STR),
            _f("FirstName", STR),
            _f("LastName", STR),
            _f("Email", STR),
            _f("Title", STR),
            _f("Department", STR),
            _f("LeadSource", STR),
            _f("CreatedDate", TS),
            _f("LastModifiedDate", TS),
        ),
    ),
    "Opportunity": SalesforceObjectSpec(
        object_name="Opportunity",
        table_name="salesforce_opportunity",
        fields=(
            _f("Id", STR),
            _f("AccountId", STR),
            _f("Name", STR),
            _f("StageName", STR),
            _f("Amount", DEC),
            _f("Probability", DEC),
            _f("CloseDate", DT),
            _f("IsClosed", BOOL),
            _f("IsWon", BOOL),
            _f("Type", STR),
            _f("CreatedDate", TS),
            _f("LastModifiedDate", TS),
        ),
    ),
    "Lead": SalesforceObjectSpec(
        object_name="Lead",
        table_name="salesforce_lead",
        fields=(
            _f("Id", STR),
            _f("FirstName", STR),
            _f("LastName", STR),
            _f("Company", STR),
            _f("Email", STR),
            _f("Status", STR),
            _f("LeadSource", STR),
            _f("AnnualRevenue", DEC),
            _f("IsConverted", BOOL),
            _f("CreatedDate", TS),
            _f("LastModifiedDate", TS),
        ),
    ),
    "Task": SalesforceObjectSpec(
        object_name="Task",
        table_name="salesforce_task",
        fields=(
            _f("Id", STR),
            _f("WhoId", STR),
            _f("WhatId", STR),
            _f("Subject", STR),
            _f("Status", STR),
            _f("Priority", STR),
            _f("ActivityDate", DT),
            _f("IsClosed", BOOL),
            _f("CreatedDate", TS),
            _f("LastModifiedDate", TS),
        ),
    ),
    "Case": SalesforceObjectSpec(
        object_name="Case",
        table_name="salesforce_case",
        fields=(
            _f("Id", STR),
            _f("AccountId", STR),
            _f("ContactId", STR),
            _f("CaseNumber", STR),
            _f("Subject", STR),
            _f("Status", STR),
            _f("Priority", STR),
            _f("Origin", STR),
            _f("IsClosed", BOOL),
            _f("CreatedDate", TS),
            _f("LastModifiedDate", TS),
        ),
    ),
    "Product2": SalesforceObjectSpec(
        object_name="Product2",
        table_name="salesforce_product2",
        fields=(
            _f("Id", STR),
            _f("Name", STR),
            _f("ProductCode", STR),
            _f("Family", STR),
            _f("IsActive", BOOL),
            _f("Description", STR),
            _f("CreatedDate", TS),
            _f("LastModifiedDate", TS),
        ),
    ),
    "PricebookEntry": SalesforceObjectSpec(
        object_name="PricebookEntry",
        table_name="salesforce_pricebook_entry",
        fields=(
            _f("Id", STR),
            _f("Pricebook2Id", STR),
            _f("Product2Id", STR),
            _f("UnitPrice", DEC),
            _f("IsActive", BOOL),
            _f("UseStandardPrice", BOOL),
            _f("CreatedDate", TS),
            _f("LastModifiedDate", TS),
        ),
    ),
    "Contract": SalesforceObjectSpec(
        object_name="Contract",
        table_name="salesforce_contract",
        fields=(
            _f("Id", STR),
            _f("AccountId", STR),
            _f("ContractNumber", STR),
            _f("Status", STR),
            _f("StartDate", DT),
            _f("ContractTerm", INT),
            _f("CreatedDate", TS),
            _f("LastModifiedDate", TS),
        ),
    ),
    "Asset": SalesforceObjectSpec(
        object_name="Asset",
        table_name="salesforce_asset",
        fields=(
            _f("Id", STR),
            _f("AccountId", STR),
            _f("Product2Id", STR),
            _f("Name", STR),
            _f("SerialNumber", STR),
            _f("Status", STR),
            _f("Price", DEC),
            _f("Quantity", INT),
            _f("PurchaseDate", DT),
            _f("CreatedDate", TS),
            _f("LastModifiedDate", TS),
        ),
    ),
}

DEFAULT_OBJECT_LIST: List[str] = list(SALESFORCE_OBJECTS.keys())
