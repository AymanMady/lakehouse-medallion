# `spark/common/schemas.py`

> Spark schemas, derived from the domain contract (phase 4).

Reference for the public API of `spark/common/schemas.py` (74 lines),
extracted from the source code: signatures and docstrings.

## Imports

- Third-party: `pyspark`
- Project: `ingestion.generator.schemas`

## Constants

- `ENVELOPE_FIELDS` (tuple of 5 items)

## Functions

### `silver_schema`

```python
silver_schema(entity: str) -> StructType
```

The typed schema: what the entity must look like once it is clean.

### `payload_schema`

```python
payload_schema(entity: str) -> StructType
```

The schema used to parse the Bronze payload.
