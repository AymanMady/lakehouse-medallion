# `dbt/models/marts/mart_daily_sales.sql`

> Revenue per day.  
> Built from dim_date on the LEFT, not from the facts. A day with no order  
> still has to appear, with a zero: deriving the calendar from the facts would  
> silently skip it, and a flat line on a chart would look like missing data

- **Kind**: dbt model
- **Size**: 48 lines, 1 statement(s)

## Upstream dependencies

- source `gold.dim_date`
- model `int_order_lines` (via `ref`)

## Steps (CTEs, in order)

1. `lines`
2. `per_day`
