"""Schema inference and schema evolution detection."""

from typing import Any

import pandas as pd


def infer_schema(df: pd.DataFrame) -> dict[str, dict[str, Any]]:
    """Infer column types, nullability, and sample stats from a DataFrame."""
    schema: dict[str, dict[str, Any]] = {}
    for col in df.columns:
        series = df[col]
        dtype_str = str(series.dtype)
        if pd.api.types.is_integer_dtype(series):
            logical_type = "integer"
        elif pd.api.types.is_float_dtype(series):
            logical_type = "float"
        elif pd.api.types.is_bool_dtype(series):
            logical_type = "boolean"
        elif pd.api.types.is_datetime64_any_dtype(series):
            logical_type = "timestamp"
        else:
            logical_type = "string"

        null_count = int(series.isna().sum())
        non_null = series.dropna()
        sample_val = str(non_null.iloc[0]) if not non_null.empty else None
        schema[str(col)] = {
            "pandas_dtype": dtype_str,
            "logical_type": logical_type,
            "nullable": null_count > 0,
            "null_count": null_count,
            "sample": sample_val,
        }
    return schema


def detect_schema_evolution(
    previous_schema: dict[str, dict[str, Any]] | None,
    current_schema: dict[str, dict[str, Any]],
) -> dict[str, Any]:
    """Compare incoming schema against previous version and classify drift."""
    if not previous_schema:
        return {
            "has_previous": False,
            "status": "initial",
            "added_columns": list(current_schema.keys()),
            "removed_columns": [],
            "type_changes": [],
        }

    prev_cols = set(previous_schema.keys())
    curr_cols = set(current_schema.keys())

    added = sorted(curr_cols - prev_cols)
    removed = sorted(prev_cols - curr_cols)
    type_changes: list[dict[str, str]] = []

    for col in sorted(prev_cols & curr_cols):
        prev_type = previous_schema[col].get("logical_type")
        curr_type = current_schema[col].get("logical_type")
        if prev_type != curr_type:
            type_changes.append(
                {
                    "column": col,
                    "previous_type": str(prev_type),
                    "current_type": str(curr_type),
                }
            )

    if removed or type_changes:
        status = "breaking_change"
    elif added:
        status = "additive_evolution"
    else:
        status = "compatible"

    return {
        "has_previous": True,
        "status": status,
        "added_columns": added,
        "removed_columns": removed,
        "type_changes": type_changes,
    }
