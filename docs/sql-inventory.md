# SQL inventory

The 13 SQL files tracked in the repository, with their first
comment line when there is one.

| File | Lines | Description |
|---|---:|---|
| `dbt/macros/create_table_as.sql` | 57 | — |
| `dbt/models/intermediate/int_order_lines.sql` | 44 | One order line, with everything a mart needs already attached. |
| `dbt/models/marts/mart_customer_rfm.sql` | 65 | RFM segmentation: Recency, Frequency, Monetary. |
| `dbt/models/marts/mart_daily_sales.sql` | 48 | Revenue per day. |
| `dbt/models/marts/mart_monthly_revenue.sql` | 41 | Revenue per month and per country, with the month-over-month change. |
| `dbt/models/marts/mart_product_performance.sql` | 41 | How each product performs, and where it ranks inside its category. |
| `dbt/tests/assert_daily_revenue_matches_facts.sql` | 17 | The daily mart must not invent or lose revenue. |
| `dbt/tests/assert_margin_never_exceeds_revenue.sql` | 7 | Margin above revenue means the cost went negative somewhere. |
| `dbt/tests/assert_monthly_revenue_grain.sql` | 10 | The grain of the mart: exactly one row per (month, country). |
| `dbt/tests/assert_no_revenue_on_cancelled_orders.sql` | 10 | A cancelled or returned order still EXISTS and keeps its quantity, but it |
| `dbt/tests/assert_rfm_recency_is_inverted.sql` | 23 | The trap this model is most likely to fall into. |
| `docker/postgres/hive-schema/hive-schema-2.3.0.postgres.sql` | 1478 | PostgreSQL database dump |
| `docker/postgres/hive-schema/hive-txn-schema-2.3.0.postgres.sql` | 133 | Licensed to the Apache Software Foundation (ASF) under one or more |
