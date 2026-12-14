"""Databricks bronze-silver-gold ETL pipeline."""

from __future__ import annotations

import argparse

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType, TimestampType

CUSTOMER_SCHEMA = StructType([
    StructField("customer_id", StringType(), False), StructField("customer_name", StringType(), True),
    StructField("email", StringType(), True), StructField("country", StringType(), True),
])
PRODUCT_SCHEMA = StructType([
    StructField("product_id", StringType(), False), StructField("product_name", StringType(), True),
    StructField("category", StringType(), True), StructField("unit_cost", DoubleType(), True),
])
ORDER_SCHEMA = StructType([
    StructField("order_id", StringType(), False), StructField("customer_id", StringType(), True),
    StructField("product_id", StringType(), True), StructField("quantity", IntegerType(), True),
    StructField("unit_price", DoubleType(), True), StructField("order_ts", TimestampType(), True),
])


def read_sources(spark: SparkSession, input_path: str) -> tuple[DataFrame, DataFrame, DataFrame]:
    """Read JSON, CSV, and Parquet sources with explicit schemas and lineage metadata."""
    customers = spark.read.schema(CUSTOMER_SCHEMA).json(f"{input_path}/customers.json")
    products = spark.read.schema(PRODUCT_SCHEMA).option("header", True).csv(f"{input_path}/products.csv")
    orders = spark.read.schema(ORDER_SCHEMA).parquet(f"{input_path}/orders.parquet")
    return tuple(frame.withColumn("_ingested_at", F.current_timestamp()) for frame in (customers, products, orders))


def add_order_quality_columns(orders: DataFrame) -> DataFrame:
    """Mark invalid orders without dropping them, enabling quarantine and observability."""
    reason = F.when(F.col("order_id").isNull() | (F.trim(F.col("order_id")) == ""), F.lit("missing_order_id"))
    reason = reason.when(F.col("customer_id").isNull(), F.lit("missing_customer_id"))
    reason = reason.when(F.col("product_id").isNull(), F.lit("missing_product_id"))
    reason = reason.when(F.col("quantity").isNull() | (F.col("quantity") <= 0), F.lit("quantity_must_be_positive"))
    reason = reason.when(F.col("unit_price").isNull() | (F.col("unit_price") < 0), F.lit("unit_price_must_be_non_negative"))
    reason = reason.when(F.col("order_ts").isNull(), F.lit("invalid_order_timestamp"))
    return orders.withColumn("quality_reason", reason).withColumn("is_valid", reason.isNull())


def deduplicate_orders(orders: DataFrame) -> DataFrame:
    """Keep the latest copy of an order, making reruns idempotent."""
    window = Window.partitionBy("order_id").orderBy(F.col("_ingested_at").desc())
    return orders.withColumn("_row_number", F.row_number().over(window)).where(F.col("_row_number") == 1).drop("_row_number")


def build_gold_order_metrics(orders: DataFrame, customers: DataFrame, products: DataFrame) -> DataFrame:
    """Join conformed dimensions and calculate analytics-ready order metrics."""
    return (
        orders.join(customers.select("customer_id", "country"), "customer_id", "left")
        .join(products.select("product_id", "product_name", "category", "unit_cost"), "product_id", "left")
        .withColumn("order_date", F.to_date("order_ts"))
        .withColumn("revenue", F.round(F.col("quantity") * F.col("unit_price"), 2))
        .withColumn("gross_margin", F.round(F.col("revenue") - (F.col("quantity") * F.coalesce(F.col("unit_cost"), F.lit(0))), 2))
    )


def run_pipeline(spark: SparkSession, input_path: str, catalog: str, schema: str) -> None:
    """Execute the complete batch pipeline and publish Delta tables."""
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema}")
    customers, products, orders = read_sources(spark, input_path)
    for name, frame in (("customers_bronze", customers), ("products_bronze", products), ("orders_bronze", orders)):
        frame.write.format("delta").mode("append").saveAsTable(f"{catalog}.{schema}.{name}")

    valid_customers = customers.where(F.col("customer_id").isNotNull()).dropDuplicates(["customer_id"])
    valid_products = products.where(F.col("product_id").isNotNull()).dropDuplicates(["product_id"])
    checked_orders = add_order_quality_columns(orders)
    checked_orders.where(~F.col("is_valid")).write.format("delta").mode("append").saveAsTable(f"{catalog}.{schema}.orders_quarantine")
    valid_orders = deduplicate_orders(checked_orders.where(F.col("is_valid"))).drop("quality_reason", "is_valid")
    valid_orders.write.format("delta").mode("append").saveAsTable(f"{catalog}.{schema}.orders_silver")
    valid_customers.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{catalog}.{schema}.customers_silver")
    valid_products.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{catalog}.{schema}.products_silver")

    enriched = build_gold_order_metrics(valid_orders, valid_customers, valid_products)
    enriched.write.format("delta").mode("append").saveAsTable(f"{catalog}.{schema}.orders_gold")
    enriched.groupBy("order_date", "country").agg(F.sum("revenue").alias("revenue"), F.countDistinct("order_id").alias("orders")).write.format("delta").mode("append").saveAsTable(f"{catalog}.{schema}.daily_revenue_gold")
    enriched.groupBy("product_id", "product_name", "category").agg(F.sum("quantity").alias("units_sold"), F.sum("revenue").alias("revenue"), F.sum("gross_margin").alias("gross_margin")).write.format("delta").mode("append").saveAsTable(f"{catalog}.{schema}.product_performance_gold")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--input-path", required=True)
    parser.add_argument("--catalog", default="main")
    parser.add_argument("--schema", default="etl_demo")
    args = parser.parse_args()
    spark_session = SparkSession.builder.appName("multi-format-etl").getOrCreate()
    try:
        run_pipeline(spark_session, args.input_path, args.catalog, args.schema)
    finally:
        spark_session.stop()
