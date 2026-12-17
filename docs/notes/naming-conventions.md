# Naming conventions

## Layers

| Prefix | Layer |
|---|---|
| `stg_` | staging: renamed, typed, one-to-one with the source |
| `int_` | intermediate: joins and business logic |
| `fct_` | facts: events, measures |
| `dim_` | dimensions: entities |

## Columns

- `snake_case`, singular nouns, no abbreviations except well-known ones.
- Keys: `<entity>_id` for natural keys, `<entity>_sk` for surrogate keys.
- Booleans: `is_` / `has_` prefix.
- Timestamps: `_at` suffix and UTC; dates: `_date` suffix.
- Amounts: include the unit or currency (`amount_eur`, `weight_kg`).

## Files

One model per file, file name equal to the model name.
