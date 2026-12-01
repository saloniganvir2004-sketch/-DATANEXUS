"""Base connector abstraction for heterogeneous data sources."""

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
