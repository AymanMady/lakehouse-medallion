# `spark/common/monitoring.py`

> Pipeline monitoring (phase 11).

Reference for the public API of `spark/common/monitoring.py` (108 lines),
extracted from the source code: signatures and docstrings.

## Imports

- Third-party: `pyspark`
- Project: `spark.common`, `spark.common.data_quality`
- Standard library: `datetime`, `os`

## Constants

- `QUALITY_RUNS = 'quality_runs'`
- `METRICS = 'metrics'`
- `QUALITY_SCHEMA` (expression)
- `METRIC_SCHEMA` (expression)

## Functions

### `run_id`

```python
run_id() -> str
```

The id shared by every job of one pipeline run.

### `record_quality`

```python
record_quality(spark: SparkSession, report: QualityReport, threshold: float, run: str | None=None) -> None
```

### `record_metrics`

```python
record_metrics(spark: SparkSession, layer: str, values: dict[tuple[str, str], float], run: str | None=None) -> None
```

values: {(subject, metric): value}, e.g. {("fact_orders", "row_count"): 9815}.
