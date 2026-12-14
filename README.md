# Databricks Multi-Format ETL Pipeline

A portfolio-ready Databricks ETL project that ingests dummy customer, product, and order data from CSV, JSON, and Parquet files and transforms it through a bronze → silver → gold medallion architecture.

## What this demonstrates

- Spark batch ingestion for CSV, JSON, and Parquet.
- Explicit schemas and corrupt-record handling.
- Delta Lake bronze, silver, and gold tables.
- Data-quality rules and quarantine of invalid records.
- Idempotent order deduplication and Type 1 conformed dimensions.
- Gold aggregates for daily revenue and product performance.
- Databricks Asset Bundles for repeatable deployment and scheduling.
- Local unit tests for transformation and quality logic.

## Architecture

```text
data/raw/{customers.json, products.csv, orders.parquet}
                │
                ▼
     Bronze Delta tables (raw, append-only)
                │
                ▼
 Silver Delta tables + quarantined invalid records
                │
                ▼
 Gold Delta tables (analytics-ready aggregates)
```

The pipeline is written as a regular Python module rather than a notebook so it can be tested, reviewed, and scheduled as code.

## Repository layout

| Path | Purpose |
| --- | --- |
| `src/etl_pipeline.py` | Pipeline entry point and transformation functions |
| `src/generate_sample_data.py` | Generates dummy CSV, JSON, and Parquet inputs |
| `resources/etl_job.yml` | Databricks Asset Bundle workflow definition |
| `databricks.yml` | Bundle targets and deployment configuration |
| `tests/` | Unit tests for data-quality and deduplication logic |
| `data/raw/` | Small checked-in CSV/JSON sample inputs |

## Run locally

The production job expects Databricks Runtime with Spark and Delta Lake. To generate sample inputs locally:

```bash
python src/generate_sample_data.py --output-dir data/raw
```

Install development dependencies and run tests:

```bash
pip install -e '.[dev]'
pytest
```

To run the Spark pipeline on a Databricks cluster:

```bash
python src/etl_pipeline.py \
  --input-path /Volumes/main/etl_demo/raw \
  --catalog main \
  --schema etl_demo
```

## Deploy with Databricks Asset Bundles

1. Authenticate the Databricks CLI with a workspace profile or OAuth.
2. Update `workspace.host` in `databricks.yml` or supply it through your CLI profile.
3. Validate and deploy:

```bash
databricks bundle validate -t dev
databricks bundle deploy -t dev
databricks bundle run -t dev etl_pipeline_job
```

The workflow runs daily and passes catalog, schema, and input parameters into the Python task. Change the cluster size and node type to match your workspace.

## Suggested evaluation questions

- Why are bronze tables append-only while silver tables are deduplicated?
- Which expectations should stop a pipeline versus quarantine a record?
- How would Auto Loader change ingestion for continuously arriving files?
- How would you make the customer and product dimensions fully Type 2?
- Which gold tables would you expose to BI users and how would you optimize them?

## Data-quality behavior

Orders are accepted only when they have a non-empty order ID, a customer ID, a product ID, a positive quantity, a non-negative unit price, and a parseable order timestamp. Failed records are written to `<catalog>.<schema>.orders_quarantine` with a `quality_reason` column. Accepted order rows are deduplicated by `order_id`, keeping the newest ingestion record.
