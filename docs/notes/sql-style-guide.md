# SQL style guide

- Lowercase keywords and identifiers; one clause per line.
- CTEs instead of nested subqueries, each with a descriptive name.
- Explicit column lists: no `select *` in models.
- Explicit join types (`inner join`, `left join`) and `on` conditions.
- Leading commas or trailing commas, but consistently.
- Qualify columns with a table alias as soon as there is a join.
- Group by column names rather than positions in shared code.
- Comment the **why**, not the what.

```sql
with paid_orders as (
    select order_id, customer_id, amount_eur
    from {{ ref('stg_orders') }}
    where status = 'paid'
)

select customer_id, sum(amount_eur) as revenue_eur
from paid_orders
group by customer_id
```
