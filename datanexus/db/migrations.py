"""Idempotent schema initialization and versioned database migrations."""

from sqlalchemy import select
from sqlalchemy.engine import Engine

from datanexus.core.logging import get_logger
from datanexus.db.engine import Base, get_engine, get_session
from datanexus.db.models import SchemaMigration

logger = get_logger("db.migrations")

MIGRATION_HISTORY = [
    (
        "1.0.0",
        "Initial DATANEXUS metadata, lakehouse, quality, lineage, and recovery schema",
    ),
]


def run_migrations(engine: Engine | None = None) -> list[str]:
    """Create all tables and record applied schema migration versions idempotently."""
    target_engine = engine or get_engine()
    Base.metadata.create_all(bind=target_engine)

    applied: list[str] = []
    with get_session() as session:
        existing = set(session.scalars(select(SchemaMigration.version)).all())
        for version, description in MIGRATION_HISTORY:
            if version not in existing:
                session.add(SchemaMigration(version=version, description=description))
                applied.append(version)
                logger.info(
                    "migration_applied", version=version, description=description
                )

    return applied
