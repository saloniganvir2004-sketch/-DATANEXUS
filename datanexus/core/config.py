"""Centralized configuration management for DATANEXUS."""

from functools import lru_cache
from pathlib import Path
from typing import Literal

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict

PROJECT_ROOT = Path(__file__).resolve().parents[2]


class Settings(BaseSettings):
    """Application settings loaded from environment variables and `.env`."""

    model_config = SettingsConfigDict(
        env_file=str(PROJECT_ROOT / ".env"),
        env_file_encoding="utf-8",
        extra="ignore",
        case_sensitive=False,
    )

    datanexus_env: Literal["development", "testing", "production"] = "development"
    datanexus_log_level: str = "INFO"

    # API & Dashboard
    datanexus_api_host: str = "127.0.0.1"
    datanexus_api_port: int = 8000
    datanexus_dashboard_port: int = 8501
    datanexus_api_base_url: str = "http://127.0.0.1:8000"

    # Database (PostgreSQL primary; SQLite supported for isolated unit tests)
    datanexus_database_url: str = (
        "postgresql+psycopg://datanexus:datanexus_local_dev@127.0.0.1:55432/datanexus"
    )

    # Java & PySpark
    java_home: str = "/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home"
    spark_local_ip: str = "127.0.0.1"
    datanexus_spark_master: str = "local[4]"
    datanexus_spark_driver_memory: str = "2g"
    datanexus_spark_shuffle_partitions: int = 8

    # Storage paths
    datanexus_lakehouse_root: Path = Field(default=PROJECT_ROOT / "data" / "lakehouse")
    datanexus_upload_root: Path = Field(default=PROJECT_ROOT / "data" / "uploads")
    datanexus_raw_samples_root: Path = Field(
        default=PROJECT_ROOT / "data" / "raw_samples"
    )
    datanexus_benchmark_results_root: Path = Field(
        default=PROJECT_ROOT / "benchmarks" / "results"
    )
    datanexus_max_upload_mb: int = 50

    # Streaming
    datanexus_stream_mode: Literal["local", "kafka"] = "local"
    kafka_bootstrap_servers: str = "127.0.0.1:9092"
    kafka_topic_events: str = "datanexus.telemetry.events"
    kafka_topic_dlq: str = "datanexus.telemetry.dlq"

    # Optional MinIO (v2.0 Docker profile)
    datanexus_minio_enabled: bool = False
    minio_endpoint: str = "127.0.0.1:9000"
    minio_access_key: str = ""
    minio_secret_key: str = ""
    minio_bucket: str = "datanexus-lakehouse"

    # Security
    datanexus_allowed_api_hosts: str = "127.0.0.1,localhost"
    datanexus_allow_private_rest_ingestion: bool = True

    @property
    def lakehouse_path(self) -> Path:
        path = Path(self.datanexus_lakehouse_root)
        return path if path.is_absolute() else (PROJECT_ROOT / path).resolve()

    @property
    def upload_path(self) -> Path:
        path = Path(self.datanexus_upload_root)
        return path if path.is_absolute() else (PROJECT_ROOT / path).resolve()

    @property
    def raw_samples_path(self) -> Path:
        path = Path(self.datanexus_raw_samples_root)
        return path if path.is_absolute() else (PROJECT_ROOT / path).resolve()

    @property
    def benchmark_results_path(self) -> Path:
        path = Path(self.datanexus_benchmark_results_root)
        return path if path.is_absolute() else (PROJECT_ROOT / path).resolve()

    @property
    def allowed_hosts_list(self) -> list[str]:
        return [
            h.strip() for h in self.datanexus_allowed_api_hosts.split(",") if h.strip()
        ]

    def ensure_directories(self) -> None:
        """Create required runtime directories safely."""
        for sub in ("bronze", "silver", "gold", "dlq", "checkpoints", "stream_queue"):
            (self.lakehouse_path / sub).mkdir(parents=True, exist_ok=True)
        self.upload_path.mkdir(parents=True, exist_ok=True)
        self.raw_samples_path.mkdir(parents=True, exist_ok=True)
        self.benchmark_results_path.mkdir(parents=True, exist_ok=True)


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Return cached settings instance."""
    settings = Settings()
    settings.ensure_directories()
    return settings
