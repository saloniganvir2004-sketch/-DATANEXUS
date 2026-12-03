"""Unit tests for PySpark transformations, DuckDB SQL, and partition pruning."""

import pandas as pd

from datanexus.processing.spark_etl import SparkETLProcessor
from datanexus.processing.sql_engine import SQLProcessingEngine
from datanexus.storage.lakehouse import LakehouseStorage


def test_pyspark_silver_gold_and_partition_pruning() -> None:
    storage = LakehouseStorage()
    storage.write_dataset(
        pd.DataFrame(
            [
                {
                    "customer_id": "C1",
                    "customer_name": "Acme JP",
                    "region": "apac-jp",
                    "segment": "Enterprise",
                },
                {
                    "customer_id": "C2",
                    "customer_name": "Nova SG",
                    "region": "apac-sg",
                    "segment": "Growth",
                },
            ]
        ),
        layer="bronze",
        dataset_name="customers",
    )
    storage.write_dataset(
        pd.DataFrame(
            [
                {
                    "product_id": "P1",
                    "product_name": "Node X1",
                    "category": "Cloud Hardware",
                },
                {
                    "product_id": "P2",
                    "product_name": "Sensor S2",
                    "category": "Industrial IoT",
                },
            ]
        ),
        layer="bronze",
        dataset_name="products",
    )
    storage.write_dataset(
        pd.DataFrame(
            [
                {
                    "order_id": "O1",
                    "customer_id": "C1",
                    "product_id": "P1",
                    "quantity": 2,
                    "unit_price": 100.0,
                    "currency": "usd",
                    "status": " completed ",
                    "order_timestamp": "2026-11-10T10:00:00Z",
                },
                {
                    "order_id": "O1",
                    "customer_id": "C1",
                    "product_id": "P1",
                    "quantity": 2,
                    "unit_price": 100.0,
                    "currency": "usd",
                    "status": " completed ",
                    "order_timestamp": "2026-11-10T10:00:00Z",
                },
                {
                    "order_id": "O2",
                    "customer_id": "C2",
                    "product_id": "P2",
                    "quantity": 3,
                    "unit_price": 50.0,
                    "currency": "usd",
                    "status": "shipped",
                    "order_timestamp": "2026-11-11T12:00:00Z",
                },
            ]
        ),
        layer="bronze",
        dataset_name="orders",
    )

    spark_etl = SparkETLProcessor(storage)
    silver_res = spark_etl.transform_orders_bronze_to_silver()
    assert silver_res["output_rows"] == 2
    assert silver_res["partitions_count"] == 2

    gold_res = spark_etl.build_gold_analytics()
    assert gold_res["customer_mart_rows"] == 2
    assert gold_res["category_mart_rows"] == 2

    sql_engine = SQLProcessingEngine(storage)
    sql_res = sql_engine.run_sql_aggregation_comparison()
    assert sql_res["rows_scanned"] == 2

    pruning_res = sql_engine.run_partition_pruning_experiment(
        target_partition_value="2026-11-10"
    )
    assert pruning_res["matched_rows"] == 1
    assert pruning_res["files_pruned"] == 1
