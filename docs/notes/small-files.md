# The small files problem

Each file has a fixed cost: opening it, reading its footer, listing it in the
object store. Ten thousand 10 KB files are far slower to read than one 100 MB file.

## Causes

- Streaming jobs writing every few seconds.
- Over-partitioning (by hour and by customer).
- `repartition(200)` on a small dataset.

## Fixes

- Compact regularly: Delta `OPTIMIZE`, or rewrite a partition with
  `coalesce(n)`.
- Increase the trigger interval of streaming writes.
- Size output files to roughly 128 MB – 1 GB.

## Detect it

Count files and average size per partition; alert when the average drops
below a few megabytes.
