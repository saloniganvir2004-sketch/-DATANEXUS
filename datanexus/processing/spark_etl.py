"""PySpark batch transformations: cleaning, normalization, deduplication, joins, and Gold marts."""

import shutil
import time
from typing import Any

import pandas as pd
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from datanexus.core.exceptions import ProcessingError
from datanexus.core.logging import get_logger
from datanexus.db.engine import get_engine, get_session
from datanexus.db.models import LineageEdge
from datanexus.processing.spark_session import get_spark_session
from datanexus.storage.lakehouse import LakehouseStorage

logger = get_logger("processing.spark_etl")


class SparkETLProcessor:
    """Executes distributed Spark transformations across Bronze -> Silver -> Gold."""

    def __init__(self, storage: LakehouseStorage | None = None) -> None:
        self.storage = storage or LakehouseStorage()

    def transform_orders_bronze_to_silver(
        self,
        *,
        bronze_dataset: str = "orders",
        silver_dataset: str = "orders_clean",
        partition_by: str = "order_date",
        run_id: str | None = None,
    ) -> dict[str, Any]:
        """Clean, normalize, deduplicate, and partition orders using PySpark."""
        t0 = time.perf_counter()
        spark = get_spark_session()
        bronze_dir = self.storage.dataset_dir("bronze", bronze_dataset)
        if not bronze_dir.exists():
            raise ProcessingError(f"Bronze dataset '{bronze_dataset}' does not exist.")

        try:
            df = spark.read.parquet(str(bronze_dir))
            input_count = df.count()
            if input_count == 0:
                return {
                    "asset_id": f"silver.{silver_dataset}",
                    "layer": "silver",
                    "dataset_name": silver_dataset,
                    "engine": "pyspark",
                    "spark_version": spark.version,
                    "input_rows": 0,
                    "output_rows": 0,
                    "duration_ms": round((time.perf_counter() - t0) * 1000.0, 2),
                    "throughput_rps": 0.0,
                }

            cleaned = (
                df.withColumn("order_id", F.trim(F.col("order_id").cast("string")))
                .withColumn("customer_id", F.trim(F.col("customer_id").cast("string")))
                .withColumn("product_id", F.trim(F.col("product_id").cast("string")))
                .withColumn("status", F.lower(F.trim(F.col("status").cast("string"))))
                .withColumn(
                    "currency",
                    F.upper(F.trim(F.coalesce(F.col("currency"), F.lit("USD")))),
                )
                .withColumn("quantity", F.col("quantity").cast("int"))
                .withColumn(
                    "unit_price", F.round(F.col("unit_price").cast("double"), 2)
                )
                .withColumn(
                    "total_amount",
                    F.round(F.col("quantity") * F.col("unit_price"), 2),
                )
                .withColumn("order_ts", F.to_timestamp(F.col("order_timestamp")))
                .withColumn(
                    "order_date", F.date_format(F.col("order_ts"), "yyyy-MM-dd")
                )
                .filter(
                    F.col("order_id").isNotNull()
                    & F.col("customer_id").isNotNull()
                    & (F.col("quantity") > 0)
                    & (F.col("unit_price") >= 0)
                )
            )

            dedup_window = Window.partitionBy("order_id").orderBy(
                F.col("order_ts").desc_nulls_last()
            )
            deduped: DataFrame = (
                cleaned.withColumn("_rn", F.row_number().over(dedup_window))
                .filter(F.col("_rn") == 1)
                .drop("_rn")
            )

            silver_dir = self.storage.dataset_dir("silver", silver_dataset)
            shutil.rmtree(silver_dir, ignore_errors=True)
            silver_dir.mkdir(parents=True, exist_ok=True)

            writer = deduped.write.mode("overwrite")
            partition_cols = [partition_by] if partition_by in deduped.columns else []
            if partition_cols:
                writer = writer.partitionBy(*partition_cols)
            writer.parquet(str(silver_dir))

            pdf = pd.read_parquet(silver_dir)
            output_count = len(pdf)
            pdf.to_sql(
                f"silver_{silver_dataset}",
                get_engine(),
                if_exists="replace",
                index=False,
                method="multi",
                chunksize=1000,
            )

            schema_map = {
                f.name: str(f.dataType.simpleString()) for f in deduped.schema.fields
            }
            meta = self.storage.register_external_write(
                layer="silver",
                dataset_name=silver_dataset,
                storage_format="parquet",
                storage_path=silver_dir,
                pg_table_name=f"silver_{silver_dataset}",
                row_count=output_count,
                partition_columns=partition_cols,
                schema_json=schema_map,
            )

            self._record_lineage(
                run_id=run_id,
                source_asset=f"bronze.{bronze_dataset}",
                source_layer="bronze",
                target_asset=f"silver.{silver_dataset}",
                target_layer="silver",
                transformation_name="spark_clean_normalize_dedup",
                transformation_type="pyspark",
                column_mapping={
                    "order_id": "order_id",
                    "quantity,unit_price": "total_amount",
                    "order_timestamp": "order_date",
                },
            )

            elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 2)
            logger.info(
                "spark_silver_transform_complete",
                input_rows=input_count,
                output_rows=output_count,
                duration_ms=elapsed_ms,
            )
            return {
                **meta,
                "engine": "pyspark",
                "spark_version": spark.version,
                "input_rows": int(input_count),
                "output_rows": output_count,
                "duration_ms": elapsed_ms,
                "throughput_rps": round(
                    output_count / max(elapsed_ms / 1000.0, 0.001), 2
                ),
            }
        except Exception as exc:
            if isinstance(exc, ProcessingError):
                raise
            raise ProcessingError(
                f"PySpark Silver transformation failed: {exc}"
            ) from exc

    def build_gold_analytics(
        self,
        *,
        orders_silver: str = "orders_clean",
        customers_bronze: str = "customers",
        products_bronze: str = "products",
        gold_customer_dataset: str = "customer_revenue_mart",
        gold_category_dataset: str = "category_performance_mart",
        run_id: str | None = None,
    ) -> dict[str, Any]:
        """Join Silver orders with Customers and Products via PySpark to build Gold marts."""
        t0 = time.perf_counter()
        spark = get_spark_session()

        orders_dir = self.storage.dataset_dir("silver", orders_silver)
        customers_dir = self.storage.dataset_dir("bronze", customers_bronze)
        products_dir = self.storage.dataset_dir("bronze", products_bronze)

        if (
            not orders_dir.exists()
            or not customers_dir.exists()
            or not products_dir.exists()
        ):
            raise ProcessingError(
                "Required Silver orders or Bronze customers/products datasets are missing."
            )

        try:
            orders_df = spark.read.parquet(str(orders_dir))
            customers_df = spark.read.parquet(str(customers_dir)).drop(
                "_dn_record_hash", "_dn_ingested_at", "_dn_source"
            )
            products_df = spark.read.parquet(str(products_dir)).drop(
                "_dn_record_hash", "_dn_ingested_at", "_dn_source"
            )

            enriched = (
                orders_df.filter(F.col("status") != "cancelled")
                .join(customers_df, on="customer_id", how="left")
                .join(products_df, on="product_id", how="left")
                .withColumn("region", F.coalesce(F.col("region"), F.lit("unknown")))
                .withColumn(
                    "category", F.coalesce(F.col("category"), F.lit("uncategorized"))
                )
            )

            # Gold Mart 1: Customer Revenue Mart with regional rank window function
            cust_agg = enriched.groupBy(
                "customer_id", "customer_name", "region", "segment"
            ).agg(
                F.count("order_id").alias("total_orders"),
                F.sum("quantity").alias("total_units"),
                F.round(F.sum("total_amount"), 2).alias("total_revenue"),
                F.round(F.avg("total_amount"), 2).alias("avg_order_value"),
                F.min("order_date").alias("first_order_date"),
                F.max("order_date").alias("last_order_date"),
            )
            rank_win = Window.partitionBy("region").orderBy(
                F.col("total_revenue").desc()
            )
            cust_mart = cust_agg.withColumn(
                "regional_revenue_rank", F.dense_rank().over(rank_win)
            )

            gold_cust_dir = self.storage.dataset_dir("gold", gold_customer_dataset)
            shutil.rmtree(gold_cust_dir, ignore_errors=True)
            gold_cust_dir.mkdir(parents=True, exist_ok=True)
            cust_mart.write.mode("overwrite").partitionBy("region").parquet(
                str(gold_cust_dir)
            )

            cust_pdf = pd.read_parquet(gold_cust_dir)
            cust_pdf.to_sql(
                f"gold_{gold_customer_dataset}",
                get_engine(),
                if_exists="replace",
                index=False,
                method="multi",
                chunksize=1000,
            )
            self.storage.register_external_write(
                layer="gold",
                dataset_name=gold_customer_dataset,
                storage_format="parquet",
                storage_path=gold_cust_dir,
                pg_table_name=f"gold_{gold_customer_dataset}",
                row_count=len(cust_pdf),
                partition_columns=["region"],
                schema_json={
                    f.name: str(f.dataType.simpleString())
                    for f in cust_mart.schema.fields
                },
            )

            # Gold Mart 2: Category Performance Mart
            cat_mart = (
                enriched.groupBy("category", "region")
                .agg(
                    F.countDistinct("order_id").alias("order_count"),
                    F.countDistinct("customer_id").alias("unique_customers"),
                    F.sum("quantity").alias("units_sold"),
                    F.round(F.sum("total_amount"), 2).alias("gross_revenue"),
                    F.round(F.avg("total_amount"), 2).alias("avg_ticket_size"),
                )
                .orderBy(F.col("gross_revenue").desc())
            )
            gold_cat_dir = self.storage.dataset_dir("gold", gold_category_dataset)
            shutil.rmtree(gold_cat_dir, ignore_errors=True)
            gold_cat_dir.mkdir(parents=True, exist_ok=True)
            cat_mart.write.mode("overwrite").parquet(str(gold_cat_dir))

            cat_pdf = pd.read_parquet(gold_cat_dir)
            cat_pdf.to_sql(
                f"gold_{gold_category_dataset}",
                get_engine(),
                if_exists="replace",
                index=False,
                method="multi",
                chunksize=1000,
            )
            self.storage.register_external_write(
                layer="gold",
                dataset_name=gold_category_dataset,
                storage_format="parquet",
                storage_path=gold_cat_dir,
                pg_table_name=f"gold_{gold_category_dataset}",
                row_count=len(cat_pdf),
                partition_columns=[],
                schema_json={
                    f.name: str(f.dataType.simpleString())
                    for f in cat_mart.schema.fields
                },
            )

            for src_layer, src_name in [
                ("silver", orders_silver),
                ("bronze", customers_bronze),
                ("bronze", products_bronze),
            ]:
                for target_name in (gold_customer_dataset, gold_category_dataset):
                    self._record_lineage(
                        run_id=run_id,
                        source_asset=f"{src_layer}.{src_name}",
                        source_layer=src_layer,
                        target_asset=f"gold.{target_name}",
                        target_layer="gold",
                        transformation_name="spark_join_aggregate_mart",
                        transformation_type="pyspark",
                        column_mapping={
                            "total_amount": "total_revenue",
                            "region": "region",
                        },
                    )

            elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 2)
            total_mart_rows = len(cust_pdf) + len(cat_pdf)
            return {
                "engine": "pyspark",
                "duration_ms": elapsed_ms,
                "customer_mart_rows": len(cust_pdf),
                "category_mart_rows": len(cat_pdf),
                "output_rows": total_mart_rows,
                "records_out": total_mart_rows,
                "enriched_input_rows": int(enriched.count()),
            }
        except Exception as exc:
            if isinstance(exc, ProcessingError):
                raise
            raise ProcessingError(f"PySpark Gold transformation failed: {exc}") from exc

    def _record_lineage(
        self,
        *,
        run_id: str | None,
        source_asset: str,
        source_layer: str,
        target_asset: str,
        target_layer: str,
        transformation_name: str,
        transformation_type: str,
        column_mapping: dict[str, str],
    ) -> None:
        with get_session() as session:
            session.add(
                LineageEdge(
                    run_id=run_id,
                    source_asset=source_asset,
                    source_layer=source_layer,
                    target_asset=target_asset,
                    target_layer=target_layer,
                    transformation_name=transformation_name,
                    transformation_type=transformation_type,
                    column_mapping=column_mapping,
                )
            )
