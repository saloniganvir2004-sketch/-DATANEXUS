"""Unit tests for multi-source ingestion, schema evolution, deduplication, and watermarks."""

import json
from pathlib import Path

import pandas as pd
import pytest

from datanexus.core.exceptions import SchemaDriftError
from datanexus.ingestion.engine import IngestionEngine
from datanexus.ingestion.schema_detector import detect_schema_evolution, infer_schema
from datanexus.sources.csv_source import CSVSourceConnector
from datanexus.sources.json_source import JSONSourceConnector


def test_schema_inference_and_evolution() -> None:
    df1 = pd.DataFrame({"order_id": ["O1", "O2"], "amount": [10.5, 20.0]})
    df2 = pd.DataFrame({"order_id": ["O3"], "amount": [30.0], "channel": ["web"]})

    s1 = infer_schema(df1)
    s2 = infer_schema(df2)
    evo = detect_schema_evolution(s1, s2)
    assert evo["status"] == "additive_evolution"
    assert evo["added_columns"] == ["channel"]

    df3 = pd.DataFrame({"order_id": ["O4"]})
    breaking = detect_schema_evolution(s1, infer_schema(df3))
    assert breaking["status"] == "breaking_change"
    assert breaking["removed_columns"] == ["amount"]


def test_incremental_ingestion_and_deduplication(tmp_path: Path) -> None:
    csv_file = tmp_path / "orders_p1.csv"
    pd.DataFrame(
        [
            {"order_id": "O1", "amount": 50.0, "updated_at": "2026-11-01T10:00:00Z"},
            {"order_id": "O2", "amount": 75.0, "updated_at": "2026-11-01T11:00:00Z"},
            {"order_id": "O2", "amount": 75.0, "updated_at": "2026-11-01T11:00:00Z"},
        ]
    ).to_csv(csv_file, index=False)

    engine = IngestionEngine()
    res1 = engine.ingest(
        CSVSourceConnector(csv_file),
        dataset_name="test_orders",
        mode="incremental",
        watermark_column="updated_at",
        dedup_keys=["order_id"],
    )
    assert res1["records_read"] == 3
    assert res1["records_ingested"] == 2
    assert res1["duplicates_skipped"] == 1
    assert res1["watermark_value"] == "2026-11-01T11:00:00+00:00"

    # Incremental JSON delta with an older duplicate + 1 new record + schema evolution
    json_file = tmp_path / "orders_p2.json"
    json_file.write_text(
        json.dumps(
            [
                {
                    "order_id": "O2",
                    "amount": 75.0,
                    "updated_at": "2026-11-01T11:00:00Z",
                    "channel": "api",
                },
                {
                    "order_id": "O3",
                    "amount": 90.0,
                    "updated_at": "2026-11-01T12:00:00Z",
                    "channel": "api",
                },
            ]
        ),
        encoding="utf-8",
    )
    res2 = engine.ingest(
        JSONSourceConnector(json_file),
        dataset_name="test_orders",
        mode="incremental",
        watermark_column="updated_at",
        dedup_keys=["order_id"],
    )
    assert res2["records_ingested"] == 1
    assert res2["schema_version"] == 2
    assert res2["schema_evolution"]["status"] == "additive_evolution"


def test_breaking_schema_rejected_when_disallowed(tmp_path: Path) -> None:
    f1 = tmp_path / "f1.csv"
    pd.DataFrame([{"id": 1, "val": 10}]).to_csv(f1, index=False)
    engine = IngestionEngine()
    engine.ingest(CSVSourceConnector(f1), dataset_name="strict_ds", mode="batch")

    f2 = tmp_path / "f2.csv"
    pd.DataFrame([{"id": 2}]).to_csv(f2, index=False)
    with pytest.raises(SchemaDriftError):
        engine.ingest(
            CSVSourceConnector(f2),
            dataset_name="strict_ds",
            mode="batch",
            allow_schema_evolution=False,
        )


def test_batch_resets_incremental_watermark_and_utc_ordering(tmp_path: Path) -> None:
    inc_file = tmp_path / "orders_inc.json"
    inc_file.write_text(
        json.dumps([{"order_id": "O9", "updated_at": "2026-11-27T02:00:00Z"}]),
        encoding="utf-8",
    )
    batch_file = tmp_path / "orders_batch.csv"
    pd.DataFrame(
        [{"order_id": "O1", "updated_at": "2026-11-24T12:00:00+00:00"}]
    ).to_csv(batch_file, index=False)

    engine = IngestionEngine()
    # First run sets incremental watermark to 2026-11-27
    r_inc1 = engine.ingest(
        JSONSourceConnector(inc_file),
        dataset_name="wm_orders",
        mode="incremental",
        watermark_column="updated_at",
        dedup_keys=["order_id"],
    )
    assert r_inc1["records_ingested"] == 1

    # Full batch refresh resets watermark back to batch snapshot max (2026-11-24)
    r_batch = engine.ingest(
        CSVSourceConnector(batch_file),
        dataset_name="wm_orders",
        mode="batch",
        watermark_column="updated_at",
        dedup_keys=["order_id"],
    )
    assert r_batch["records_ingested"] == 1

    # Subsequent incremental run picks up 2026-11-27 again despite Z vs +00:00 formatting
    r_inc2 = engine.ingest(
        JSONSourceConnector(inc_file),
        dataset_name="wm_orders",
        mode="incremental",
        watermark_column="updated_at",
        dedup_keys=["order_id"],
    )
    assert r_inc2["records_ingested"] == 1
