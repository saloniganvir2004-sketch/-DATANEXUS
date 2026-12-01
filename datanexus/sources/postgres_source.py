"""PostgreSQL / SQLAlchemy relational table source connector."""

import pandas as pd
from sqlalchemy import text
from sqlalchemy.engine import Engine

from datanexus.core.exceptions import IngestionError
from datanexus.core.security import validate_identifier
from datanexus.db.engine import get_engine
from datanexus.sources.base import DataSourceConnector, SourceReadResult


class PostgresSourceConnector(DataSourceConnector):
    """Reads rows from a relational PostgreSQL (or SQLAlchemy) table with safe SQL."""

    source_type = "postgres"

    def __init__(
        self,
        table_name: str,
        *,
        engine: Engine | None = None,
        source_name: str | None = None,
    ) -> None:
        self.table_name = validate_identifier(table_name, label="table_name")
        self.engine = engine or get_engine()
        self.source_name = source_name or f"pg:{self.table_name}"

    def read(
        self,
        *,
        watermark_column: str | None = None,
        since_watermark: str | None = None,
        limit: int | None = None,
    ) -> SourceReadResult:
        params: dict[str, str | int] = {}
        query = f"SELECT * FROM {self.table_name}"
        if watermark_column:
            wm_col = validate_identifier(watermark_column, label="watermark_column")
            if since_watermark is not None:
                query += f" WHERE CAST({wm_col} AS TEXT) > :since_wm"
                params["since_wm"] = str(since_watermark)
            query += f" ORDER BY {wm_col} ASC"
        if limit is not None and limit > 0:
            query += " LIMIT :row_limit"
            params["row_limit"] = int(limit)

        try:
            with self.engine.connect() as conn:
                df = pd.read_sql_query(text(query), conn, params=params)
        except Exception as exc:
            raise IngestionError(
                f"PostgreSQL source read failed for table '{self.table_name}': {exc}"
            ) from exc

        new_watermark: str | None = None
        if watermark_column and watermark_column in df.columns and not df.empty:
            new_watermark = str(df[watermark_column].astype(str).max())

        return SourceReadResult(
            dataframe=df,
            source_name=self.source_name,
            source_type=self.source_type,
            watermark_column=watermark_column,
            watermark_value=new_watermark,
            metadata={"table_name": self.table_name},
        )
