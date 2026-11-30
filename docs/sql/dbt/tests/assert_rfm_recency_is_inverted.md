# `dbt/tests/assert_rfm_recency_is_inverted.sql`

> The trap this model is most likely to fall into.  
> Recency is scored backwards: FEWER days since the last order must give a  
> HIGHER r_score. Get the inversion wrong and the model quietly labels your  
> best customers as churned - with no error, no NULL, nothing to notice.

- **Kind**: dbt model
- **Size**: 23 lines, 1 statement(s)

## Upstream dependencies

- model `mart_customer_rfm` (via `ref`)

## Steps (CTEs, in order)

1. `bounds`
2. `scores`
