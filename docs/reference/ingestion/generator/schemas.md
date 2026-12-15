# `ingestion/generator/schemas.py`

> THE DOMAIN CONTRACT (phase 2).

Reference for the public API of `ingestion/generator/schemas.py` (144 lines),
extracted from the source code: signatures and docstrings.

## Constants

- `ENTITIES` (dict with 6 keys)
- `BUSINESS_KEYS` (dict with 6 keys)
- `FOREIGN_KEYS` (dict with 4 keys)
- `TOPICS = {name: name for name in ENTITIES}`
- `CURRENCIES = ('MRU', 'EUR', 'USD', 'MAD', 'XOF')`
- `ORDER_STATUSES` (tuple of 6 items)
- `PAYMENT_METHODS` (tuple of 4 items)
- `PAYMENT_STATUSES = ('authorised', 'captured', 'failed', 'refunded')`
- `SHIPMENT_STATUSES` (tuple of 5 items)
- `CHANNELS = ('web', 'mobile_app', 'marketplace', 'phone')`
- `SEGMENTS = ('consumer', 'business', 'vip')`
- `COUNTRIES` (tuple of 6 items)
- `CATEGORIES` (dict with 4 keys)
- `REVENUE_STATUSES = ('paid', 'shipped', 'delivered')`
- `ENVELOPE_FIELDS` (tuple of 6 items)

## Functions

### `event_type_for`

```python
event_type_for(entity: str) -> str
```

`orders` -> `order_created`. One event family per entity here.
