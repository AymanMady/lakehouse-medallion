# `dbt/models/intermediate/int_order_lines.sql`

> One order line, with everything a mart needs already attached.  
> Ephemeral on purpose: dbt compiles it as a CTE inside each mart that uses  
> it. No table is created, so this step costs nothing in storage and can never  
> go stale behind the marts that depend on it.

- **Kind**: dbt model
- **Size**: 44 lines, 1 statement(s)

## Upstream dependencies

- source `gold.dim_customer`
- source `gold.dim_date`
- source `gold.dim_product`
- source `gold.fact_order_items`
