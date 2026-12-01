"""Base connector abstraction and shared watermark filtering for data sources."""

from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from typing import Any

import pandas as pd


@dataclass
class SourceReadResult:
    """Standardized output produced by any source connector."""

    dataframe: pd.DataFrame
    source_name: str
    source_type: str
    watermark_column: str | None = None
    watermark_value: str | None = None
    metadata: dict[str, Any] = field(default_factory=dict)


def apply_watermark_filter(
    df: pd.DataFrame,
    watermark_column: str | None,
    since_watermark: str | None,
) -> tuple[pd.DataFrame, str | None]:
    """Filter DataFrame rows strictly newer than since_watermark and compute max watermark."""
    if not watermark_column or watermark_column not in df.columns or df.empty:
        return df, None

    series = df[watermark_column]
    parsed_dt = pd.to_datetime(series, errors="coerce", utc=True)
    non_null_count = int(series.notna().sum())

    # Use UTC datetime comparison when the column represents timestamps
    if non_null_count > 0 and int(parsed_dt.notna().sum()) == non_null_count:
        filtered_dt = parsed_dt
        if since_watermark is not None:
            since_dt = pd.to_datetime(since_watermark, errors="coerce", utc=True)
            if pd.notna(since_dt):
                mask = parsed_dt > since_dt
                df = df[mask].copy()
                filtered_dt = parsed_dt[mask]
        if df.empty:
            return df, None
        max_dt = filtered_dt.max()
        return df, (max_dt.to_pydatetime().isoformat() if pd.notna(max_dt) else None)

    col_as_str = series.astype(str)
    if since_watermark is not None:
        df = df[col_as_str > str(since_watermark)].copy()
    if df.empty:
        return df, None
    return df, str(df[watermark_column].astype(str).max())


class DataSourceConnector(ABC):
    """Abstract base class for batch and incremental data source connectors."""

    source_type: str = "generic"

    @abstractmethod
    def read(
        self,
        *,
        watermark_column: str | None = None,
        since_watermark: str | None = None,
        limit: int | None = None,
    ) -> SourceReadResult:
        """Read records from the source, optionally filtering incrementally by watermark."""
