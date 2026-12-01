"""Pytest fixtures providing isolated test DB and temporary lakehouse storage."""

from pathlib import Path

import pytest

from datanexus.core.config import get_settings
from datanexus.db.engine import init_db_engine
from datanexus.db.migrations import run_migrations


@pytest.fixture(autouse=True)
def isolated_env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """Isolate database and lakehouse directories per test."""
    db_file = tmp_path / "test_datanexus.db"
    lakehouse_dir = tmp_path / "lakehouse"
    upload_dir = tmp_path / "uploads"
    bench_dir = tmp_path / "bench_results"
    lakehouse_dir.mkdir(parents=True, exist_ok=True)
    upload_dir.mkdir(parents=True, exist_ok=True)
    bench_dir.mkdir(parents=True, exist_ok=True)

    monkeypatch.setenv("DATANEXUS_ENV", "testing")
    monkeypatch.setenv("DATANEXUS_DATABASE_URL", f"sqlite:///{db_file}")
    monkeypatch.setenv("DATANEXUS_LAKEHOUSE_ROOT", str(lakehouse_dir))
    monkeypatch.setenv("DATANEXUS_UPLOAD_ROOT", str(upload_dir))
    monkeypatch.setenv("DATANEXUS_BENCHMARK_RESULTS_ROOT", str(bench_dir))
    monkeypatch.setenv("DATANEXUS_SPARK_MASTER", "local[2]")
    monkeypatch.setenv("DATANEXUS_SPARK_SHUFFLE_PARTITIONS", "2")

    get_settings.cache_clear()
    settings = get_settings()
    settings.ensure_directories()

    engine = init_db_engine(f"sqlite:///{db_file}")
    run_migrations(engine)
    yield settings
    get_settings.cache_clear()
