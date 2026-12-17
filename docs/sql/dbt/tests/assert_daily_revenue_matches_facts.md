# `dbt/tests/assert_daily_revenue_matches_facts.sql`

> The daily mart must not invent or lose revenue.  
> A tolerance of 1 unit, not exact equality: fact_orders rounds the sum ONCE  
> while fact_order_items rounds EACH line, so the two grains legitimately  
> differ by a few cents over thousands of lines. Demanding exact equality

- **Kind**: dbt model
- **Size**: 17 lines, 1 statement(s)

## Upstream dependencies

- source `gold.fact_order_items`
- model `mart_daily_sales` (via `ref`)

## Steps (CTEs, in order)

1. `mart`
2. `facts`
