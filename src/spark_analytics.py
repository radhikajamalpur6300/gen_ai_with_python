"""Perform PySpark-based analytics on generated e-commerce data."""

from __future__ import annotations

import csv
import json
import logging
from pathlib import Path
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from .config import PROCESSED_DATA_DIR, RAW_DATA_DIR, configure_logging

configure_logging()
logger = logging.getLogger(__name__)


def create_spark_session(app_name: str = "ecommerce-analytics") -> SparkSession:
    """Create and return a local Spark session."""
    logger.info("Creating Spark session with app name %s", app_name)
    return SparkSession.builder.appName(app_name).master("local[*]").getOrCreate()


class SalesAnalytics:
    """Provide reusable analytics methods for e-commerce data."""

    def __init__(self, data_dir: str | Path | None = None, spark: SparkSession | None = None) -> None:
        self.spark = spark or create_spark_session()
        self.data_dir = Path(data_dir) if data_dir is not None else RAW_DATA_DIR
        self.customers_df: DataFrame | None = None
        self.products_df: DataFrame | None = None
        self.orders_df: DataFrame | None = None
        self.joined_df: DataFrame | None = None

    def _load_datasets(self) -> tuple[DataFrame, DataFrame, DataFrame]:
        if self.customers_df is not None and self.products_df is not None and self.orders_df is not None:
            return self.customers_df, self.products_df, self.orders_df

        customers_path = self.data_dir / "customers.parquet"
        products_path = self.data_dir / "products.parquet"
        orders_path = self.data_dir / "orders.parquet"

        if customers_path.exists() and products_path.exists() and orders_path.exists():
            self.customers_df = self.spark.read.parquet(str(customers_path))
            self.products_df = self.spark.read.parquet(str(products_path))
            self.orders_df = self.spark.read.parquet(str(orders_path))
        else:
            csv_customers_path = self.data_dir / "customers.csv"
            csv_products_path = self.data_dir / "products.csv"
            csv_orders_path = self.data_dir / "orders.csv"

            self.customers_df = self.spark.read.csv(str(csv_customers_path), header=True, inferSchema=True)
            self.products_df = self.spark.read.csv(str(csv_products_path), header=True, inferSchema=True)
            self.orders_df = self.spark.read.csv(str(csv_orders_path), header=True, inferSchema=True)

            try:
                self.customers_df.write.mode("overwrite").parquet(str(customers_path))
                self.products_df.write.mode("overwrite").parquet(str(products_path))
                self.orders_df.write.mode("overwrite").parquet(str(orders_path))
            except Exception as exc:  # pragma: no cover - environment-dependent
                logger.warning("Parquet write failed; falling back to CSV data: %s", exc)

        self.orders_df = (
            self.orders_df.withColumn("quantity", F.col("quantity").cast("int"))
            .withColumn("unit_price", F.col("unit_price").cast("double"))
            .withColumn("total_amount", F.col("total_amount").cast("double"))
        )

        return self.customers_df, self.products_df, self.orders_df

    def _get_joined_df(self) -> DataFrame:
        if self.joined_df is not None:
            return self.joined_df

        customers_df, products_df, orders_df = self._load_datasets()
        self.joined_df = (
            orders_df.join(customers_df, on="customer_id", how="left")
            .join(products_df, on="product_id", how="left")
        )
        return self.joined_df

    def top_customers(self) -> DataFrame:
        """Return the top customers ranked by revenue."""
        joined_df = self._get_joined_df()
        return (
            joined_df.groupBy("customer_id", "name")
            .agg(F.sum("total_amount").alias("revenue"), F.countDistinct("order_id").alias("order_count"))
            .orderBy(F.col("revenue").desc())
        )

    def sales_by_category(self) -> DataFrame:
        """Return revenue by product category."""
        joined_df = self._get_joined_df()
        return (
            joined_df.groupBy("category")
            .agg(F.sum("total_amount").alias("revenue"))
            .orderBy(F.col("revenue").desc())
        )

    def monthly_trends(self) -> DataFrame:
        """Return monthly revenue trends."""
        joined_df = self._get_joined_df()
        return (
            joined_df.withColumn("order_date", F.to_date(F.col("order_date")))
            .withColumn("order_month", F.date_format(F.col("order_date"), "yyyy-MM"))
            .groupBy("order_month")
            .agg(F.sum("total_amount").alias("revenue"))
            .orderBy("order_month")
        )

    def close(self) -> None:
        """Stop the underlying Spark session if it was created by this instance."""
        if self.spark:
            self.spark.stop()


def load_datasets(
    spark: SparkSession,
    customers_path: str | Path,
    products_path: str | Path,
    orders_path: str | Path,
) -> tuple[DataFrame, DataFrame, DataFrame]:
    """Load the generated datasets into Spark DataFrames."""
    customers_df = spark.read.csv(str(customers_path), header=True, inferSchema=True)
    products_df = spark.read.csv(str(products_path), header=True, inferSchema=True)
    orders_df = spark.read.csv(str(orders_path), header=True, inferSchema=True)

    return customers_df, products_df, orders_df


def _write_csv_rows(path: Path, rows: list[dict[str, Any]]) -> None:
    """Write a list of dictionaries to a CSV file."""
    if not rows:
        path.write_text("", encoding="utf-8")
        return

    fieldnames = list(rows[0].keys())
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)


def analyze_sales(
    customers_path: str | Path,
    products_path: str | Path,
    orders_path: str | Path,
    output_dir: str | Path | None = None,
) -> dict[str, str]:
    """Generate business insights from the e-commerce datasets."""
    output_path = Path(output_dir) if output_dir is not None else PROCESSED_DATA_DIR
    output_path.mkdir(parents=True, exist_ok=True)

    spark = create_spark_session()
    try:
        customers_df, products_df, orders_df = load_datasets(spark, customers_path, products_path, orders_path)

        orders_df = (
            orders_df.withColumn("quantity", F.col("quantity").cast("int"))
            .withColumn("unit_price", F.col("unit_price").cast("double"))
            .withColumn("total_amount", F.col("total_amount").cast("double"))
        )

        joined_df = (
            orders_df.join(customers_df, on="customer_id", how="left")
            .join(products_df, on="product_id", how="left")
        )

        top_products_df = (
            joined_df.groupBy("product_id", "product_name")
            .agg(F.sum("total_amount").alias("revenue"), F.countDistinct("order_id").alias("order_count"))
            .orderBy(F.col("revenue").desc())
        )

        top_customers_df = (
            joined_df.groupBy("customer_id", "name")
            .agg(F.sum("total_amount").alias("revenue"), F.countDistinct("order_id").alias("order_count"))
            .orderBy(F.col("revenue").desc())
        )

        sales_trend_df = (
            joined_df.withColumn("order_date", F.to_date(F.col("order_date")))
            .groupBy("order_date")
            .agg(F.sum("total_amount").alias("revenue"))
            .orderBy("order_date")
        )

        summary = {
            "total_orders": int(joined_df.count()),
            "total_revenue": round(float(joined_df.agg(F.sum("total_amount")).collect()[0][0] or 0.0), 2),
            "average_order_value": round(
                float(joined_df.agg(F.avg("total_amount")).collect()[0][0] or 0.0),
                2,
            ),
        }

        top_products_path = output_path / "top_products.csv"
        top_customers_path = output_path / "top_customers.csv"
        sales_trend_path = output_path / "sales_trend.csv"
        summary_path = output_path / "business_summary.json"

        _write_csv_rows(
            top_products_path,
            [row.asDict() for row in top_products_df.collect()],
        )
        _write_csv_rows(
            top_customers_path,
            [row.asDict() for row in top_customers_df.collect()],
        )
        _write_csv_rows(
            sales_trend_path,
            [row.asDict() for row in sales_trend_df.collect()],
        )
        summary_path.write_text(json.dumps(summary, indent=2), encoding="utf-8")

        logger.info("Analytics completed and saved to %s", output_path)
        return {
            "summary": str(summary_path),
            "top_products": str(top_products_path),
            "top_customers": str(top_customers_path),
            "sales_trend": str(sales_trend_path),
        }
    finally:
        spark.stop()


if __name__ == "__main__":
    analyze_sales(
        customers_path="data/raw/customers.csv",
        products_path="data/raw/products.csv",
        orders_path="data/raw/orders.csv",
    )
