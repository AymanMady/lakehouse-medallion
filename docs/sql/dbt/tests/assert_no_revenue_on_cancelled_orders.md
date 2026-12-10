# `dbt/tests/assert_no_revenue_on_cancelled_orders.sql`

> A cancelled or returned order still EXISTS and keeps its quantity, but it  
> must bring in zero revenue. Excluding it entirely would be a different  
> decision, and a wrong one: it would understate the order count.  
> This is a business rule, so it is tested rather than trusted.

- **Kind**: dbt model
- **Size**: 10 lines, 1 statement(s)

## Upstream dependencies

- source `gold.fact_orders`
