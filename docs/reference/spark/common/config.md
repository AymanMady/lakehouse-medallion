# `spark/common/config.py`

> Where things live, and how to reach them (phases 4 to 7).

Reference for the public API of `spark/common/config.py` (41 lines),
extracted from the source code: signatures and docstrings.

## Imports

- Standard library: `os`

## Constants

- `BUCKET = os.getenv('LAKEHOUSE_BUCKET', 'lakehouse')`
- `KAFKA_BOOTSTRAP = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'kafka:9092')`
- `BRONZE = f's3a://{BUCKET}/bronze'`
- `SILVER = f's3a://{BUCKET}/silver'`
- `GOLD = f's3a://{BUCKET}/gold'`
- `QUARANTINE = f's3a://{BUCKET}/quarantine'`
- `MONITORING = f's3a://{BUCKET}/monitoring'`
- `CHECKPOINTS = f's3a://{BUCKET}/_checkpoints'`
- `DATABASES` (dict with 5 keys)
- `LOCAL_RAW = os.getenv('LAKEHOUSE_RAW_DIR', '/opt/lakehouse/data/raw')`

## Functions

### `table_path`

```python
table_path(layer: str, name: str) -> str
```

### `checkpoint_path`

```python
checkpoint_path(job: str) -> str
```

### `describe`

```python
describe() -> str
```
