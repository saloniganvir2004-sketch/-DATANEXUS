"""Declarative data quality rule specifications."""

from dataclasses import dataclass, field
from typing import Any, Literal

RuleType = Literal[
    "required_columns",
    "not_null",
    "unique",
    "numeric_range",
    "allowed_values",
    "dtype_numeric",
    "referential_integrity",
    "freshness",
]


@dataclass
class QualityRuleSpec:
    """Single validation rule applied to a dataset."""

    name: str
    rule_type: RuleType
    column: str | None = None
    columns: list[str] = field(default_factory=list)
    min_value: float | None = None
    max_value: float | None = None
    allowed_values: list[Any] = field(default_factory=list)
    reference_layer: str | None = None
    reference_dataset: str | None = None
    reference_column: str | None = None
    max_age_seconds: float | None = None
    weight: float = 1.0
    quarantine_on_fail: bool = True
