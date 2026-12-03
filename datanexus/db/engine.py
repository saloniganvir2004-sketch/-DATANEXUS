"""SQLAlchemy 2.0 database engine and session management."""

from collections.abc import Generator
from contextlib import contextmanager

from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import DeclarativeBase, Session, sessionmaker

from datanexus.core.config import get_settings
from datanexus.core.logging import get_logger
from datanexus.core.security import redact_url_credentials

logger = get_logger("db.engine")


class Base(DeclarativeBase):
    """Base ORM class for DATANEXUS metadata and warehouse tables."""


_ENGINE: Engine | None = None
_SESSION_FACTORY: sessionmaker[Session] | None = None


def build_engine(database_url: str | None = None) -> Engine:
    """Create a SQLAlchemy engine for PostgreSQL or SQLite."""
    url = database_url or get_settings().datanexus_database_url
    connect_args = {}
    kwargs: dict = {"pool_pre_ping": True, "future": True}
    if url.startswith("sqlite"):
        connect_args = {"check_same_thread": False}
    else:
        kwargs["pool_size"] = 10
        kwargs["max_overflow"] = 15

    logger.info("db_engine_initializing", database_url=redact_url_credentials(url))
    return create_engine(url, connect_args=connect_args, **kwargs)


def init_db_engine(database_url: str | None = None) -> Engine:
    """Initialize global engine and session factory."""
    global _ENGINE, _SESSION_FACTORY
    _ENGINE = build_engine(database_url)
    _SESSION_FACTORY = sessionmaker(
        bind=_ENGINE, autoflush=False, autocommit=False, expire_on_commit=False
    )
    return _ENGINE


def get_engine() -> Engine:
    """Return active SQLAlchemy engine, initializing lazily if needed."""
    if _ENGINE is None:
        return init_db_engine()
    return _ENGINE


def get_session_factory() -> sessionmaker[Session]:
    """Return active session factory."""
    if _SESSION_FACTORY is None:
        init_db_engine()
    assert _SESSION_FACTORY is not None
    return _SESSION_FACTORY


@contextmanager
def get_session() -> Generator[Session, None, None]:
    """Context-managed database session with automatic rollback on exception."""
    factory = get_session_factory()
    session = factory()
    try:
        yield session
        session.commit()
    except BaseException:
        session.rollback()
        raise
    finally:
        session.close()


def check_db_health() -> dict[str, str | bool]:
    """Verify database connectivity with a lightweight query."""
    try:
        engine = get_engine()
        with engine.connect() as conn:
            conn.execute(text("SELECT 1"))
        return {"connected": True, "dialect": engine.dialect.name}
    except SQLAlchemyError as exc:
        return {"connected": False, "dialect": "unknown", "error": str(exc)}
