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
            {"order_id": "O1", "qty": 5, "status": "shipped"},     # duplicate
        ]
    )
    rules = [
        QualityRuleSpec(name="nn_id", rule_type="not_null", column="order_id"),
        QualityRuleSpec(name="uniq_id", rule_type="unique", column="order_id"),
        QualityRuleSpec(name="pos_qty", rule_type="numeric_range", column="qty", min_value=1, max_value=100),
        QualityRuleSpec(name="enum_st", rule_type="allowed_values", column="status", allowed_values=["completed", "shipped"]),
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
        QualityRuleSpec(name="r2", rule_type="numeric_range", column="amount", min_value=0, max_value=1000),
    ]
    suite = rules_to_suite("orders_suite", rules)
    assert suite["expectation_suite_name"] == "orders_suite"
    parsed = suite_to_rules(suite)
    assert len(parsed) == 2
    assert parsed[0].rule_type == "not_null"
    assert parsed[1].min_value == 0
