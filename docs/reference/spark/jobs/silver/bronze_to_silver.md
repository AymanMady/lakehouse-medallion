# `spark/jobs/silver/bronze_to_silver.py`

> PHASE 5 & 6 - BRONZE -> SILVER, with quarantine.

Reference for the public API of `spark/jobs/silver/bronze_to_silver.py` (283 lines),
extracted from the source code: signatures and docstrings.

## Imports

- Third-party: `pyspark`
- Project: `ingestion.generator.schemas`, `spark.common`, `spark.common.data_quality`, `spark.common.monitoring`, `spark.common.schemas`, `spark.common.session`, `spark.jobs.silver.rules`
- Standard library: `argparse`, `sys`

## Constants

- `LOG = get_logger('silver')`
- `ORDER` (list of 6 items)

## Functions

### `parse_payload`

```python
parse_payload(bronze: DataFrame, entity: str) -> DataFrame
```

Bronze text -> one column per field, still as text.

### `cast_types`

```python
cast_types(df: DataFrame, entity: str) -> DataFrame
```

Text -> target types. A cast that fails yields NULL, without raising.

### `check_foreign_keys`

```python
check_foreign_keys(df: DataFrame, entity: str, silver: dict[str, DataFrame]) -> DataFrame
```

Flag orphan rows with a `fk_orphan_<field>` error.

### `deduplicate`

```python
deduplicate(df: DataFrame, key: str, order_by: str) -> tuple[DataFrame, int]
```

Keep the most recent row per business key.

### `write_silver`

```python
write_silver(valid: DataFrame, entity: str, spark) -> None
```

Idempotent write: MERGE on the business key.

### `write_quarantine`

```python
write_quarantine(invalid: DataFrame, entity: str, spark) -> None
```

The rejects, with their reason and their original payload.

### `annotate`

```python
annotate(parsed: DataFrame, entity: str, silver: dict[str, DataFrame]) -> tuple[DataFrame, int]
```

Steps 3 to 7: every row, valid or not, with its list of violated rules.

### `process`

```python
process(spark, entity: str, silver: dict[str, DataFrame], min_ratio: float) -> QualityReport
```

### `main`

```python
main(argv: list[str] | None=None) -> int
```

## Usage

This module is also a script:

```bash
python spark/jobs/silver/bronze_to_silver.py
```
