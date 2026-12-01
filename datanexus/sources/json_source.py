"""JSON and NDJSON/JSONL dataset connector."""

import json
from pathlib import Path

import pandas as pd

from datanexus.core.exceptions import IngestionError
from datanexus.sources.base import DataSourceConnector, SourceReadResult


class JSONSourceConnector(DataSourceConnector):
    """Reads semi-structured JSON arrays or newline-delimited JSON files."""

    source_type = "json"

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
            raise IngestionError(f"JSON source file not found: {self.file_path}")

        try:
            suffix = self.file_path.suffix.lower()
            if suffix in {".ndjson", ".jsonl"}:
                df = pd.read_json(self.file_path, lines=True)
            else:
                raw_text = self.file_path.read_text(encoding="utf-8")
                payload = json.loads(raw_text)
                if isinstance(payload, dict):
                    if "records" in payload and isinstance(payload["records"], list):
                        payload = payload["records"]
                    elif "data" in payload and isinstance(payload["data"], list):
                        payload = payload["data"]
                    else:
                        payload = [payload]
                df = pd.json_normalize(payload)
        except Exception as exc:
            raise IngestionError(
                f"Failed to parse JSON '{self.file_path.name}': {exc}"
            ) from exc

        new_watermark: str | None = None
        if watermark_column and watermark_column in df.columns:
            col_as_str = df[watermark_column].astype(str)
            if since_watermark is not None:
                df = df[col_as_str > str(since_watermark)].copy()
            if not df.empty:
                new_watermark = str(df[watermark_column].astype(str).max())

        if limit is not None and limit > 0:
            df = df.head(limit).copy()

        return SourceReadResult(
            dataframe=df,
            source_name=self.source_name,
            source_type=self.source_type,
            watermark_column=watermark_column,
            watermark_value=new_watermark,
            metadata={"file_path": str(self.file_path), "file_size_bytes": self.file_path.stat().st_size},
        )
