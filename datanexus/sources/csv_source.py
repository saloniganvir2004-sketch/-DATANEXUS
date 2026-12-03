"""CSV dataset connector."""

from pathlib import Path

import pandas as pd

from datanexus.core.exceptions import IngestionError
from datanexus.sources.base import (
    DataSourceConnector,
    SourceReadResult,
    apply_watermark_filter,
)


class CSVSourceConnector(DataSourceConnector):
    """Reads structured CSV files with optional incremental watermark filtering."""

    source_type = "csv"

    def __init__(self, file_path: Path, source_name: str | None = None) -> None:
        self.file_path = Path(file_path)
        self.source_name = source_name or self.file_path.name

    def read(
        self,
        *,
        watermark_column: str | None = None,
        since_watermark: str | None = None,
        limit: int | None = None,
    ) -> SourceReadResult:
        if not self.file_path.exists():
            raise IngestionError(f"CSV source file not found: {self.file_path}")

        try:
            df = pd.read_csv(self.file_path, low_memory=False)
        except Exception as exc:
            raise IngestionError(
                f"Failed to parse CSV '{self.file_path.name}': {exc}"
            ) from exc

        df, new_watermark = apply_watermark_filter(
            df, watermark_column, since_watermark
        )

        if limit is not None and limit > 0:
            df = df.head(limit).copy()

        return SourceReadResult(
            dataframe=df,
            source_name=self.source_name,
            source_type=self.source_type,
            watermark_column=watermark_column,
            watermark_value=new_watermark,
            metadata={
                "file_path": str(self.file_path),
                "file_size_bytes": self.file_path.stat().st_size,
            },
        )
