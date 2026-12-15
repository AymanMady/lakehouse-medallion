# dbt model layering

## Staging (`stg_`)

- One model per source table, materialized as a **view**.
- Renaming, casting, light cleaning. No joins, no business logic.
- The only layer allowed to call `source()`.

## Intermediate (`int_`)

- Reusable building blocks: joins, re-grainings, pivots.
- Not exposed to BI tools. Ephemeral or views unless they are expensive.

## Marts (`fct_`, `dim_`, `mart_`)

- Business-facing tables, materialized as **tables** (or incremental).
- One clear grain per model, documented in the YAML file.

## Rules of thumb

- References only go downstream: marts read intermediate or staging, never the
  other way round.
- If two marts repeat the same join, move it to an intermediate model.
- `dbt ls --select +fct_orders` shows everything a model depends on;
  `dbt ls --select fct_orders+` everything that depends on it.
