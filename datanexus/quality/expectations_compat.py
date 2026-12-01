"""Great Expectations-compatible expectation suite parser/exporter."""

from typing import Any

from datanexus.quality.rules import QualityRuleSpec


def suite_to_rules(suite: dict[str, Any]) -> list[QualityRuleSpec]:
    """Translate a Great Expectations JSON suite into DATANEXUS QualityRuleSpec objects."""
    rules: list[QualityRuleSpec] = []
    for idx, exp in enumerate(suite.get("expectations", [])):
        exp_type = exp.get("expectation_type", "")
        kwargs = exp.get("kwargs", {})
        col = kwargs.get("column")

        if exp_type == "expect_column_values_to_not_be_null" and col:
            rules.append(
                QualityRuleSpec(
                    name=f"ge_not_null_{col}_{idx}",
                    rule_type="not_null",
                    column=col,
                )
            )
        elif exp_type == "expect_column_values_to_be_unique" and col:
            rules.append(
                QualityRuleSpec(
                    name=f"ge_unique_{col}_{idx}",
                    rule_type="unique",
                    column=col,
                )
            )
        elif exp_type == "expect_column_values_to_be_between" and col:
            rules.append(
                QualityRuleSpec(
                    name=f"ge_range_{col}_{idx}",
                    rule_type="numeric_range",
                    column=col,
                    min_value=kwargs.get("min_value"),
                    max_value=kwargs.get("max_value"),
                )
            )
        elif exp_type == "expect_column_values_to_be_in_set" and col:
            rules.append(
                QualityRuleSpec(
                    name=f"ge_enum_{col}_{idx}",
                    rule_type="allowed_values",
                    column=col,
                    allowed_values=list(kwargs.get("value_set", [])),
                )
            )
    return rules


def rules_to_suite(suite_name: str, rules: list[QualityRuleSpec]) -> dict[str, Any]:
    """Export DATANEXUS rules to a Great Expectations-compatible JSON expectation suite."""
    expectations: list[dict[str, Any]] = []
    for r in rules:
        if r.rule_type == "not_null" and r.column:
            expectations.append(
                {
                    "expectation_type": "expect_column_values_to_not_be_null",
                    "kwargs": {"column": r.column},
                }
            )
        elif r.rule_type == "unique" and r.column:
            expectations.append(
                {
                    "expectation_type": "expect_column_values_to_be_unique",
                    "kwargs": {"column": r.column},
                }
            )
        elif r.rule_type == "numeric_range" and r.column:
            expectations.append(
                {
                    "expectation_type": "expect_column_values_to_be_between",
                    "kwargs": {
                        "column": r.column,
                        "min_value": r.min_value,
                        "max_value": r.max_value,
                    },
                }
            )
        elif r.rule_type == "allowed_values" and r.column:
            expectations.append(
                {
                    "expectation_type": "expect_column_values_to_be_in_set",
                    "kwargs": {"column": r.column, "value_set": r.allowed_values},
                }
            )
    return {
        "expectation_suite_name": suite_name,
        "meta": {"engine": "datanexus-ge-compat-v1"},
        "expectations": expectations,
    }
