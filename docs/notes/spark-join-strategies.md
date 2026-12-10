# Spark join strategies

| Strategy | When Spark uses it | Cost |
|---|---|---|
| Broadcast hash join | one side below `spark.sql.autoBroadcastJoinThreshold` (10 MB default) | no shuffle of the large side |
| Sort-merge join | default for two large tables | both sides shuffled and sorted |
| Shuffle hash join | one side much smaller but too big to broadcast | shuffle, no sort |

## Forcing a broadcast

```python
from pyspark.sql.functions import broadcast
facts.join(broadcast(dim_store), "store_id")
```

Only do this when the small side really fits in executor memory: a broadcast
that is too large fails the job with an out-of-memory error on the driver.

## Checking the plan

`df.explain("formatted")` shows `BroadcastHashJoin` or `SortMergeJoin`. Check it
after any change to table sizes or filters.

## Common pitfalls

- Joining on columns of different types (`int` vs `string`) forces casts and
  can silently produce no matches.
- `null` keys never match in an equi-join; filter them or coalesce them first
  if they carry meaning.
