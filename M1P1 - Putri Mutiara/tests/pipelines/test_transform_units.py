"""Database-free checks of pure pipeline helpers and cross-component consistency.

These tests need no PostgreSQL, Airflow or raw data. Passing them does NOT prove the pipeline works
end to end; see docs/phase3_final_audit.md for what still needs a runtime run.
"""
from __future__ import annotations

import re
from datetime import date, datetime, timezone
from decimal import Decimal
from pathlib import Path

import pytest

from engine.llm.catalog import TABLES
from pipelines.common import EXPECTED_FILES, SOURCE_CONTRACT, dataset_name, parse_ts
from pipelines.gold.build_gold import _allocate, _date
from pipelines.silver.build_silver import _convert, _normalize, _reason

ROOT = Path(__file__).parents[2]
KNOWN = {"customers": {"C1"}, "products": {"P1"}, "orders": {"O1"}, "promotions": set()}


def test_parse_ts_normalizes_offsets_to_utc():
    assert parse_ts("2026-09-14T02:32:00+07:00") == datetime(2026, 9, 13, 19, 32, tzinfo=timezone.utc)
    assert parse_ts("2026-09-14T02:32:00Z") == datetime(2026, 9, 14, 2, 32, tzinfo=timezone.utc)
    assert parse_ts("2026-09-14T02:32:00") == datetime(2026, 9, 14, 2, 32, tzinfo=timezone.utc)
    assert parse_ts("not-a-time") is None and parse_ts(None) is None


def test_normalize_converts_timestamp_to_utc_and_uppercases_status_fields():
    row = _normalize(
        {
            "event_type": " payment_captured ",
            "occurred_at_utc": "2026-09-14T02:32:00+07:00",
            "store_id": "  ",
            "payload": {"channel": "web", "order_id": " ORD-1 "},
        }
    )
    assert row["event_type"] == "PAYMENT_CAPTURED"
    assert row["occurred_at_utc"] == "2026-09-13T19:32:00Z"
    assert row["store_id"] is None
    assert row["payload"]["channel"] == "WEB" and row["payload"]["order_id"] == "ORD-1"


def test_convert_accepts_valid_values_and_rejects_invalid_ones():
    assert _convert("3", "int") == 3
    assert _convert("2.50", "decimal") == 2.5
    for bad, kind in (("abc", "int"), (1.5, "int"), (True, "int"), ("NaN", "decimal"), ("2026-02-30", "date")):
        with pytest.raises(ValueError):
            _convert(bad, kind)


def _item(**override):
    row = {"order_item_id": "I1", "order_id": "O1", "product_id": "P1", "quantity": 1,
           "unit_price": 10.0, "item_discount_amount": 0}
    row.update(override)
    return row


def test_order_item_rejection_reasons():
    assert _reason("order_items", _item(), KNOWN) is None
    assert _reason("order_items", _item(quantity=-2), KNOWN)[0] == "NEGATIVE_QUANTITY"
    assert _reason("order_items", _item(product_id="PROD-MISSING"), KNOWN)[0] == "MISSING_PRODUCT"
    assert _reason("order_items", _item(order_id="O9"), KNOWN)[0] == "MISSING_ORDER"
    assert _reason("order_items", _item(quantity=None), KNOWN)[0] == "MISSING_REQUIRED"


def test_order_and_event_missing_references_are_rejected():
    order = {"order_id": "O2", "customer_id": "C9", "ordered_at_utc": "2026-07-18T05:24:00Z",
             "updated_at_utc": "2026-07-19T01:24:00Z", "status": "PLACED", "sales_channel": "WEB",
             "shipping_revenue": 0, "store_id": None}
    assert _reason("orders", order, KNOWN)[0] == "MISSING_CUSTOMER"
    event = {"event_id": "E1", "event_type": "PAYMENT_CAPTURED", "occurred_at_utc": "2026-07-17T14:21:00Z",
             "ingested_at_utc": "2026-07-17T18:21:00Z",
             "payload": {"order_id": "O9", "payment_id": "PAY-1", "amount": 10.5}}
    assert _reason("payment_events", event, KNOWN)[0] == "MISSING_ORDER"


def test_source_contract_covers_every_expected_raw_file():
    assert set(SOURCE_CONTRACT) == {dataset_name(rel) for rel in EXPECTED_FILES}


def test_gold_allocation_preserves_the_total_and_handles_degenerate_weights():
    shares = _allocate(Decimal("10.00"), [Decimal("1"), Decimal("1"), Decimal("1")])
    assert shares == [Decimal("3.33"), Decimal("3.33"), Decimal("3.34")]
    assert sum(shares, Decimal(0)) == Decimal("10.00")
    assert _allocate(Decimal("5"), []) == []
    assert _allocate(Decimal("5"), [Decimal(0), Decimal(0)]) == [Decimal(0), Decimal("5")]


def test_gold_date_extraction():
    assert _date("2026-09-13T19:32:00Z") == date(2026, 9, 13)
    assert _date(None) is None and _date("bad") is None


def _gold_sql_columns() -> dict[str, list[str]]:
    sql = (ROOT / "database/schemas/gold.sql").read_text(encoding="utf-8")
    tables: dict[str, list[str]] = {}
    for match in re.finditer(r"CREATE TABLE IF NOT EXISTS (gold\.\w+) \((.*?)\n\);", sql, re.S):
        columns = []
        for line in match.group(2).splitlines():
            line = line.strip()
            if line and not line.startswith("PRIMARY KEY"):
                columns.append(line.split()[0])
        tables[match.group(1)] = columns
    return tables


def _yaml_catalog_columns() -> dict[str, list[str]]:
    tables: dict[str, list[str]] = {}
    current = None
    for line in (ROOT / "engine/llm/schema_catalog.yaml").read_text(encoding="utf-8").splitlines():
        header = re.match(r"^  (gold\.\w+):\s*$", line)
        if header:
            current = header.group(1)
        elif current and line.strip().startswith("columns:"):
            tables[current] = [c.strip() for c in line.split("[", 1)[1].rsplit("]", 1)[0].split(",")]
    return tables


def test_engine_catalogs_match_the_gold_contract():
    gold = _gold_sql_columns()
    yaml_catalog = _yaml_catalog_columns()
    assert len(gold) == 5
    assert set(gold) == set(TABLES) == set(yaml_catalog)
    for table, columns in gold.items():
        assert sorted(TABLES[table]["columns"]) == sorted(columns), table
        assert sorted(yaml_catalog[table]) == sorted(columns), table


SYNCED_FILES = (
    "dags/dag.py",
    "database/schemas/bronze.sql",
    "database/schemas/silver.sql",
    "database/schemas/ops.sql",
    "pipelines/common.py",
    "pipelines/quality_gate.py",
    "pipelines/bronze/build_bronze.py",
    "pipelines/silver/build_silver.py",
    "pipelines/gold/build_gold.py",
)


def test_submission_copies_match_the_project_sources():
    for relative in SYNCED_FILES:
        assert (ROOT / relative).read_bytes() == (ROOT / "submission" / relative).read_bytes(), relative
