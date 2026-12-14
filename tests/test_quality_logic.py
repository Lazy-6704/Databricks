"""Focused tests for the pipeline's business rules."""

import pytest

pytest.importorskip("pyspark")
from pyspark.sql import SparkSession, functions as F

from etl_pipeline import add_order_quality_columns, deduplicate_orders


@pytest.fixture(scope="session")
def spark():
    session = SparkSession.builder.master("local[2]").appName("etl-tests").getOrCreate()
    yield session
    session.stop()


def test_invalid_orders_are_explained(spark):
    rows = [("O1", "C1", "P1", 0, 10.0, None), ("O2", "C1", "P1", 1, 10.0, "2026-01-01T00:00:00")]
    frame = spark.createDataFrame(rows, "order_id string, customer_id string, product_id string, quantity int, unit_price double, order_ts string").withColumn("order_ts", F.to_timestamp("order_ts")).withColumn("_ingested_at", F.current_timestamp())
    result = add_order_quality_columns(frame).orderBy("order_id").collect()
    assert result[0].quality_reason == "quantity_must_be_positive"
    assert result[1].is_valid is True


def test_deduplicate_keeps_latest_ingestion(spark):
    rows = [("O1", 10, "2026-01-01"), ("O1", 20, "2026-01-02")]
    frame = spark.createDataFrame(rows, "order_id string, quantity int, _ingested_at string").withColumn("_ingested_at", F.to_timestamp("_ingested_at"))
    result = deduplicate_orders(frame).collect()
    assert len(result) == 1
    assert result[0].quantity == 20
