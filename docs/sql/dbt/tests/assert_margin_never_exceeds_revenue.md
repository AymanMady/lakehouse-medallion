# `dbt/tests/assert_margin_never_exceeds_revenue.sql`

> Margin above revenue means the cost went negative somewhere.  
> Silver already rejects a negative unit_cost, so this test guards the JOIN:  
> a product matched to the wrong cost would show up here.

- **Kind**: dbt model
- **Size**: 7 lines, 1 statement(s)

## Upstream dependencies

- model `mart_product_performance` (via `ref`)
