"""Unit tests for Data Quality Engine, Great Expectations compatibility, and DLQ."""

import pandas as pd

from datanexus.quality.engine import DataQualityEngine
from datanexus.quality.expectations_compat import rules_to_suite, suite_to_rules
from datanexus.quality.rules import QualityRuleSpec


def test_quality_engine_scores_and_quarantines_bad_rows() -> None:
    df = pd.DataFrame(
        [
            {"order_id": "O1", "qty": 2, "status": "completed"},
            {"order_id": "O2", "qty": -3, "status": "completed"},  # bad range
            {"order_id": None, "qty": 1, "status": "bad_status"},  # null + bad enum
            {"order_id": "O1", "qty": 5, "status": "shipped"},  # duplicate
        ]
    )
    rules = [
        QualityRuleSpec(name="nn_id", rule_type="not_null", column="order_id"),
        QualityRuleSpec(name="uniq_id", rule_type="unique", column="order_id"),
        QualityRuleSpec(
            name="pos_qty",
            rule_type="numeric_range",
            column="qty",
            min_value=1,
            max_value=100,
        ),
        QualityRuleSpec(
            name="enum_st",
            rule_type="allowed_values",
            column="status",
            allowed_values=["completed", "shipped"],
        ),
    ]

    res = DataQualityEngine().validate(
        df, dataset_name="orders_dq_test", layer="bronze", rules=rules
    )
    assert res["total_records"] == 4
    assert res["passed_records"] == 1
    assert res["rejected_records"] == 3
    assert 0.0 < res["quality_score"] < 100.0
    assert res["quarantine_path"] is not None


def test_great_expectations_suite_roundtrip() -> None:
    rules = [
        QualityRuleSpec(name="r1", rule_type="not_null", column="customer_id"),
        QualityRuleSpec(
            name="r2",
            rule_type="numeric_range",
            column="amount",
            min_value=0,
            max_value=1000,
        ),
    ]
    suite = rules_to_suite("orders_suite", rules)
    assert suite["expectation_suite_name"] == "orders_suite"
    parsed = suite_to_rules(suite)
    assert len(parsed) == 2
    assert parsed[0].rule_type == "not_null"
    assert parsed[1].min_value == 0


def test_dlq_safe_replay_promotes_only_valid_and_keeps_corrupt() -> None:
    from datanexus.storage.lakehouse import LakehouseStorage

    storage = LakehouseStorage()
    storage.write_dataset(
        pd.DataFrame([{"customer_id": "C1", "customer_name": "Acme"}]),
        layer="bronze",
        dataset_name="customers",
    )
    storage.write_dataset(
        pd.DataFrame(
            [
                {
                    "order_id": "O_BASE",
                    "customer_id": "C1",
                    "product_id": "P1",
                    "quantity": 1,
                    "unit_price": 10.0,
                    "currency": "USD",
                    "status": "completed",
                }
            ]
        ),
        layer="bronze",
        dataset_name="orders",
    )

    dq = DataQualityEngine(storage)
    quarantine_df = pd.DataFrame(
        [
            # Whitespace-only issue -> safe to normalize & promote
            {
                "order_id": "O_FIXABLE",
                "customer_id": "C1",
                "product_id": "P1",
                "quantity": 2,
                "unit_price": 25.0,
                "currency": "usd",
                "status": " completed ",
            },
            # Negative quantity -> must stay quarantined
            {
                "order_id": "O_BAD_QTY",
                "customer_id": "C1",
                "product_id": "P1",
                "quantity": -4,
                "unit_price": 25.0,
                "currency": "usd",
                "status": "completed",
            },
            # Invalid foreign key -> must stay quarantined
            {
                "order_id": "O_BAD_FK",
                "customer_id": "C_MISSING",
                "product_id": "P1",
                "quantity": 1,
                "unit_price": 25.0,
                "currency": "usd",
                "status": "completed",
            },
        ]
    )
    dq.validate(
        quarantine_df,
        dataset_name="orders",
        layer="bronze",
        rules=[
            QualityRuleSpec(
                name="qty_pos",
                rule_type="numeric_range",
                column="quantity",
                min_value=1,
                max_value=500,
            ),
            QualityRuleSpec(
                name="enum_st",
                rule_type="allowed_values",
                column="status",
                allowed_values=["completed"],
            ),
            QualityRuleSpec(
                name="fk_cust",
                rule_type="referential_integrity",
                column="customer_id",
                reference_layer="bronze",
                reference_dataset="customers",
                reference_column="customer_id",
            ),
        ],
    )
    replay_res = dq.replay_dlq(dataset_name="orders")
    assert replay_res["inspected"] == 3
    assert replay_res["remediated_and_loaded"] == 1
    assert replay_res["still_invalid_quarantined"] == 2

    bronze_orders = storage.read_dataset("bronze", "orders")
    assert "O_FIXABLE" in set(bronze_orders["order_id"])
    assert "O_BAD_QTY" not in set(bronze_orders["order_id"])
    assert "O_BAD_FK" not in set(bronze_orders["order_id"])
