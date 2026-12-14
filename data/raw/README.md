# Raw sample data

This folder contains the checked-in JSON and CSV source samples. The order source is generated as Parquet because Parquet is binary:

```bash
python src/generate_sample_data.py --output-dir data/raw
```

The command creates `orders.parquet` alongside these files using Spark.
