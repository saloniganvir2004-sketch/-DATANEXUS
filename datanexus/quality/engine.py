"""Data Quality Engine: evaluates rules, scores datasets, and quarantines bad records."""

import json
import uuid
from datetime import datetime, timezone
from typing import Any

import pandas as pd

from datanexus.core.logging import get_logger
from datanexus.db.engine import get_session
from datanexus.db.models import DataQualityReport, RejectedRecord
from datanexus.quality.rules import QualityRuleSpec
from datanexus.storage.lakehouse import LakehouseStorage

logger = get_logger("quality.engine")


class DataQualityEngine:
    """Validates DataFrames against QualityRuleSpec lists and quarantines violations."""

    def __init__(self, storage: LakehouseStorage | None = None) -> None:
        self.storage = storage or LakehouseStorage()

    def validate(
        self,
        df: pd.DataFrame,
        *,
        dataset_name: str,
        layer: str,
        rules: list[QualityRuleSpec],
        run_id: str | None = None,
        schema_drift: dict[str, Any] | None = None,
        persist_report: bool = True,
    ) -> dict[str, Any]:
        total_records = int(len(df))
        report_id = f"dq_{uuid.uuid4().hex[:12]}"
        if total_records == 0:
            result = {
                "report_id": report_id,
                "dataset_name": dataset_name,
                "layer": layer,
                "total_records": 0,
                "passed_records": 0,
                "rejected_records": 0,
                "quality_score": 100.0,
                "freshness_seconds": 0.0,
                "checks": [],
                "passed_df": df.copy(),
                "rejected_df": df.copy(),
            }
            return result

        row_invalid_reasons: list[list[str]] = [[] for _ in range(total_records)]
        row_invalid_rules: list[list[str]] = [[] for _ in range(total_records)]
        checks_summary: list[dict[str, Any]] = []
        freshness_seconds: float | None = None

        total_weight = sum(r.weight for r in rules) or 1.0
        weighted_pass_sum = 0.0

        for rule in rules:
            failed_indices: set[int] = set()
            reason_msg = ""
            passed_rule = True

            if rule.rule_type == "required_columns":
                missing = [c for c in rule.columns if c not in df.columns]
                if missing:
                    passed_rule = False
                    reason_msg = f"Missing required columns: {missing}"
                    failed_indices = set(range(total_records))

            elif rule.rule_type == "not_null" and rule.column:
                if rule.column not in df.columns:
                    passed_rule = False
                    reason_msg = f"Column '{rule.column}' missing"
                    failed_indices = set(range(total_records))
                else:
                    null_mask = df[rule.column].isna() | (df[rule.column].astype(str).str.strip() == "")
                    failed_indices = set(df.index[null_mask].tolist())
                    passed_rule = len(failed_indices) == 0
                    reason_msg = f"Null or blank value in '{rule.column}'"

            elif rule.rule_type == "unique" and rule.column:
                if rule.column in df.columns:
                    dup_mask = df.duplicated(subset=[rule.column], keep="first")
                    failed_indices = set(df.index[dup_mask].tolist())
                    passed_rule = len(failed_indices) == 0
                    reason_msg = f"Duplicate key in '{rule.column}'"

            elif rule.rule_type == "dtype_numeric" and rule.column:
                if rule.column in df.columns:
                    coerced = pd.to_numeric(df[rule.column], errors="coerce")
                    bad_mask = coerced.isna() & df[rule.column].notna()
                    failed_indices = set(df.index[bad_mask].tolist())
                    passed_rule = len(failed_indices) == 0
                    reason_msg = f"Non-numeric value in '{rule.column}'"

            elif rule.rule_type == "numeric_range" and rule.column:
                if rule.column in df.columns:
                    coerced = pd.to_numeric(df[rule.column], errors="coerce")
                    bad_mask = coerced.isna()
                    if rule.min_value is not None:
                        bad_mask = bad_mask | (coerced < rule.min_value)
                    if rule.max_value is not None:
                        bad_mask = bad_mask | (coerced > rule.max_value)
                    failed_indices = set(df.index[bad_mask].tolist())
                    passed_rule = len(failed_indices) == 0
                    reason_msg = (
                        f"Value out of range [{rule.min_value}, {rule.max_value}] in '{rule.column}'"
                    )

            elif rule.rule_type == "allowed_values" and rule.column:
                if rule.column in df.columns:
                    allowed = set(rule.allowed_values)
                    bad_mask = ~df[rule.column].isin(allowed)
                    failed_indices = set(df.index[bad_mask].tolist())
                    passed_rule = len(failed_indices) == 0
                    reason_msg = f"Value not in allowed set for '{rule.column}'"

            elif rule.rule_type == "referential_integrity" and rule.column:
                if rule.column in df.columns and rule.reference_layer and rule.reference_dataset:
                    try:
                        ref_df = self.storage.read_dataset(
                            rule.reference_layer, rule.reference_dataset  # type: ignore[arg-type]
                        )
                        ref_col = rule.reference_column or rule.column
                        if ref_col in ref_df.columns:
                            valid_keys = set(ref_df[ref_col].dropna().astype(str))
                            bad_mask = ~df[rule.column].astype(str).isin(valid_keys)
                            failed_indices = set(df.index[bad_mask].tolist())
                            passed_rule = len(failed_indices) == 0
                            reason_msg = (
                                f"Foreign key '{rule.column}' missing in "
                                f"{rule.reference_layer}.{rule.reference_dataset}"
                            )
                    except Exception:
                        passed_rule = True

            elif rule.rule_type == "freshness" and rule.column:
                if rule.column in df.columns:
                    ts = pd.to_datetime(df[rule.column], errors="coerce", utc=True)
                    max_ts = ts.max()
                    if pd.notna(max_ts):
                        age = max(0.0, (datetime.now(timezone.utc) - max_ts.to_pydatetime()).total_seconds())
                        freshness_seconds = round(age, 2)
                        if rule.max_age_seconds is not None and age > rule.max_age_seconds:
                            passed_rule = False
                            reason_msg = f"Dataset stale: {age:.1f}s > {rule.max_age_seconds}s"

            # Convert df index values to positional indices safely
            pos_map = {idx_val: pos for pos, idx_val in enumerate(df.index)}
            failed_positions = [pos_map[i] for i in failed_indices if i in pos_map]
            if rule.quarantine_on_fail:
                for pos in failed_positions:
                    row_invalid_rules[pos].append(rule.name)
                    row_invalid_reasons[pos].append(reason_msg)

            pass_ratio = max(0.0, 1.0 - (len(failed_positions) / total_records))
            weighted_pass_sum += pass_ratio * rule.weight

            checks_summary.append(
                {
                    "rule_name": rule.name,
                    "rule_type": rule.rule_type,
                    "column": rule.column or ",".join(rule.columns),
                    "passed": passed_rule,
                    "failed_count": len(failed_positions),
                    "pass_rate_pct": round(pass_ratio * 100.0, 2),
                    "message": "OK" if passed_rule else reason_msg,
                }
            )

        reject_mask = [len(reasons) > 0 for reasons in row_invalid_reasons]
        pass_mask = [not r for r in reject_mask]

        passed_df = df.iloc[pass_mask].copy().reset_index(drop=True)
        rejected_df = df.iloc[reject_mask].copy().reset_index(drop=True)
        rejected_count = int(len(rejected_df))
        passed_count = int(len(passed_df))
        quality_score = round((weighted_pass_sum / total_weight) * 100.0, 2) if rules else 100.0

        quarantine_path: str | None = None
        if rejected_count > 0:
            dlq_dir = self.storage.root_path / "dlq" / dataset_name
            dlq_dir.mkdir(parents=True, exist_ok=True)
            q_file = dlq_dir / f"{report_id}.json"
            rejected_records_payload = []
            rejected_positions = [i for i, flag in enumerate(reject_mask) if flag]
            for pos in rejected_positions:
                payload = df.iloc[pos].where(pd.notna(df.iloc[pos]), None).to_dict()
                rejected_records_payload.append(
                    {
                        "rules": row_invalid_rules[pos],
                        "reasons": row_invalid_reasons[pos],
                        "record": payload,
                    }
                )
            q_file.write_text(json.dumps(rejected_records_payload, default=str, indent=2), encoding="utf-8")
            quarantine_path = str(q_file)

            if persist_report:
                with get_session() as session:
                    for item in rejected_records_payload[:500]:
                        session.add(
                            RejectedRecord(
                                report_id=report_id,
                                run_id=run_id,
                                dataset_name=dataset_name,
                                layer=layer,
                                rule_name=",".join(item["rules"]),
                                reason="; ".join(item["reasons"]),
                                raw_payload=json.loads(json.dumps(item["record"], default=str)),
                                quarantine_path=quarantine_path,
                            )
                        )

        if persist_report:
            with get_session() as session:
                session.add(
                    DataQualityReport(
                        report_id=report_id,
                        run_id=run_id,
                        dataset_name=dataset_name,
                        layer=layer,
                        total_records=total_records,
                        passed_records=passed_count,
                        rejected_records=rejected_count,
                        quality_score=quality_score,
                        freshness_seconds=freshness_seconds,
                        checks_json=checks_summary,
                        schema_drift_json=schema_drift or {},
                    )
                )

        logger.info(
            "dq_validation_complete",
            report_id=report_id,
            dataset=dataset_name,
            layer=layer,
            quality_score=quality_score,
            rejected=rejected_count,
        )
        return {
            "report_id": report_id,
            "dataset_name": dataset_name,
            "layer": layer,
            "total_records": total_records,
            "passed_records": passed_count,
            "rejected_records": rejected_count,
            "quality_score": quality_score,
            "freshness_seconds": freshness_seconds,
            "quarantine_path": quarantine_path,
            "checks": checks_summary,
            "passed_df": passed_df,
            "rejected_df": rejected_df,
        }
