# `ingestion/generator/generate.py`

> PHASE 2 - Synthetic e-commerce event generator.

Reference for the public API of `ingestion/generator/generate.py` (428 lines),
extracted from the source code: signatures and docstrings.

## Imports

- Third-party: `faker`
- Project: `ingestion.generator.schemas`
- Standard library: `argparse`, `datetime`, `json`, `os`, `pathlib`, `random`, `typing`, `uuid`

## Constants

- `PRESETS` (dict with 4 keys)
- `HISTORY_DAYS = 730`
- `CORRUPTIONS` (dict with 6 keys)
- `NULLABLE` (dict with 6 keys)

## Functions

### `wrap`

```python
wrap(entity: str, payload: dict[str, Any], occurred_at: datetime) -> dict[str, Any]
```

### `build_customers`

```python
build_customers(n: int, fake: Faker, rng: random.Random) -> list[dict]
```

### `build_products`

```python
build_products(n: int, fake: Faker, rng: random.Random) -> list[dict]
```

### `build_orders`

```python
build_orders(n: int, n_customers: int, rng: random.Random) -> list[dict]
```

### `build_order_items`

```python
build_order_items(orders: list[dict], products: list[dict], rng: random.Random) -> list[dict]
```

Items, and the order total derived from them.

### `build_payments`

```python
build_payments(orders: list[dict], rng: random.Random) -> list[dict]
```

### `build_shipments`

```python
build_shipments(orders: list[dict], rng: random.Random) -> list[dict]
```

### `generate`

```python
generate(*, customers: int, products: int, orders: int, seed: int, null_rate: float, duplicate_rate: float, invalid_rate: float) -> dict[str, list[dict]]
```

Return {entity: [event, ...]}, corruptions included.

### `write_jsonl`

```python
write_jsonl(events: dict[str, list[dict]], out_dir: Path) -> dict[str, int]
```

One JSON Lines file per entity - the format Spark reads natively.

### `main`

```python
main(argv: list[str] | None=None) -> int
```

## Usage

This module is also a script:

```bash
python ingestion/generator/generate.py
```
