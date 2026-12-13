# `spark/jobs/bronze/ingest_kafka.py`

> PHASE 4 - Kafka -> BRONZE (Delta on MinIO).

Reference for the public API of `spark/jobs/bronze/ingest_kafka.py` (185 lines),
extracted from the source code: signatures and docstrings.

## Imports

- Third-party: `pyspark`
- Project: `ingestion.generator.schemas`, `spark.common`, `spark.common.monitoring`, `spark.common.schemas`, `spark.common.session`
- Standard library: `argparse`, `sys`, `time`

## Constants

- `LOG = get_logger('bronze')`

## Functions

### `to_bronze`

```python
to_bronze(raw: DataFrame, entity: str) -> DataFrame
```

Kafka envelope -> Bronze columns. No cast, no cleaning, no filter.

### `ingest_batch`

```python
ingest_batch(spark, entity: str, starting: str) -> int
```

A batch run with streaming bookkeeping: everything that arrived since the previous run, then stop.

### `ingest_stream`

```python
ingest_stream(spark, entity: str, starting: str)
```

### `register`

```python
register(spark, entity: str) -> None
```

Declare the Delta path as a catalog table.

### `main`

```python
main(argv: list[str] | None=None) -> int
```

## Usage

This module is also a script:

```bash
python spark/jobs/bronze/ingest_kafka.py
```
