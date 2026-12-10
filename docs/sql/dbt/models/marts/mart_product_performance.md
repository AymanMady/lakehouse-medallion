# `dbt/models/marts/mart_product_performance.sql`

> How each product performs, and where it ranks inside its category.  
> The rank is computed here rather than in the BI tool on purpose: two  
> dashboards computing "top 10" their own way is how two teams end up  
> disagreeing about which product sells best.

- **Kind**: dbt model
- **Size**: 41 lines, 1 statement(s)

## Upstream dependencies

- model `int_order_lines` (via `ref`)

## Steps (CTEs, in order)

1. `per_product`
