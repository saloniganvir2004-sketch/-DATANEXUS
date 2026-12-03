"""Managed PySpark SparkSession factory tuned for Apple Silicon and local execution."""

import os
from pathlib import Path

from pyspark.errors import PySparkException
from pyspark.sql import SparkSession

from datanexus.core.config import get_settings
from datanexus.core.logging import get_logger

logger = get_logger("processing.spark_session")

_SPARK_SESSION: SparkSession | None = None


def configure_spark_env() -> None:
    """Ensure JAVA_HOME and SPARK_LOCAL_IP are set for Spark 4.0 compatibility."""
    settings = get_settings()
    jdk17_path = Path(settings.java_home)
    if jdk17_path.exists():
        os.environ["JAVA_HOME"] = str(jdk17_path)
    os.environ.setdefault("SPARK_LOCAL_IP", settings.spark_local_ip)


def get_spark_session(app_name: str = "DATANEXUS-Engine") -> SparkSession:
    """Return an active managed SparkSession, creating it lazily."""
    global _SPARK_SESSION
    if _SPARK_SESSION is not None:
        try:
            _ = _SPARK_SESSION.sparkContext.applicationId
            return _SPARK_SESSION
        except PySparkException:
            _SPARK_SESSION = None

    configure_spark_env()
    settings = get_settings()
    logger.info(
        "spark_session_starting",
        master=settings.datanexus_spark_master,
        driver_memory=settings.datanexus_spark_driver_memory,
        java_home=os.environ.get("JAVA_HOME"),
    )

    _SPARK_SESSION = (
        SparkSession.builder.master(settings.datanexus_spark_master)
        .appName(app_name)
        .config("spark.driver.memory", settings.datanexus_spark_driver_memory)
        .config(
            "spark.sql.shuffle.partitions",
            str(settings.datanexus_spark_shuffle_partitions),
        )
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.execution.arrow.pyspark.enabled", "true")
        .config("spark.sql.parquet.compression.codec", "snappy")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    _SPARK_SESSION.sparkContext.setLogLevel("ERROR")
    return _SPARK_SESSION


def stop_spark_session() -> None:
    """Stop the active SparkSession cleanly."""
    global _SPARK_SESSION
    if _SPARK_SESSION is not None:
        try:
            _SPARK_SESSION.stop()
        finally:
            _SPARK_SESSION = None
