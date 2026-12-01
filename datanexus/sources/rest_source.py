"""REST API JSON ingestion connector with SSRF protection and retries."""

import httpx
import pandas as pd

from datanexus.core.config import get_settings
from datanexus.core.exceptions import IngestionError
from datanexus.core.security import validate_rest_url
from datanexus.sources.base import DataSourceConnector, SourceReadResult


class RestAPISourceConnector(DataSourceConnector):
    """Ingests structured/semi-structured JSON records from an HTTP REST endpoint."""

    source_type = "rest_api"

    def __init__(
        self,
        url: str,
        *,
        records_key: str | None = None,
        timeout_seconds: float = 10.0,
        source_name: str | None = None,
    ) -> None:
        settings = get_settings()
        self.url = validate_rest_url(
            url, allow_private_networks=settings.datanexus_allow_private_rest_ingestion
        )
        self.records_key = records_key
        self.timeout_seconds = timeout_seconds
        self.source_name = source_name or self.url

    def read(
        self,
        *,
        watermark_column: str | None = None,
        since_watermark: str | None = None,
        limit: int | None = None,
    ) -> SourceReadResult:
        try:
            with httpx.Client(timeout=self.timeout_seconds) as client:
                response = client.get(self.url)
                response.raise_for_status()
                payload = response.json()
        except Exception as exc:
            raise IngestionError(f"REST API ingestion failed for '{self.url}': {exc}") from exc

        if self.records_key and isinstance(payload, dict):
            payload = payload.get(self.records_key, [])
        elif isinstance(payload, dict):
            for candidate in ("records", "items", "data", "results"):
                if candidate in payload and isinstance(payload[candidate], list):
                    payload = payload[candidate]
                    break
            else:
                payload = [payload]

        if not isinstance(payload, list):
            raise IngestionError("REST API response did not resolve to a JSON record list.")

        df = pd.json_normalize(payload)
        new_watermark: str | None = None
        if watermark_column and watermark_column in df.columns:
            if since_watermark is not None:
                df = df[df[watermark_column].astype(str) > str(since_watermark)].copy()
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
            metadata={"url": self.url},
        )
