# `dbt/models/marts/mart_customer_rfm.sql`

> RFM segmentation: Recency, Frequency, Monetary.  
> The classic way to turn an order history into something a marketing team can  
> act on. Each customer is scored 1 to 5 on three axes, and the combination  
> gives the segment.

- **Kind**: dbt model
- **Size**: 65 lines, 1 statement(s)

## Upstream dependencies

- model `int_order_lines` (via `ref`)

## Steps (CTEs, in order)

1. `per_customer`
2. `scored`
