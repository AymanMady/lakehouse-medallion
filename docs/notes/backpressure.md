# Backpressure

Backpressure is the mechanism that slows producers, or buffers data, when a
downstream stage processes more slowly than events arrive.

## With Kafka

Kafka decouples producers from consumers: it absorbs bursts on disk, and the
backlog shows up as consumer lag. The risk moves to **retention**: if the lag
exceeds `retention.ms`, unread messages are deleted.

## In Spark Structured Streaming

- `maxOffsetsPerTrigger` caps how many records a micro-batch reads, so a large
  backlog does not create one huge batch after a restart.
- Watch `inputRowsPerSecond` vs `processedRowsPerSecond` in the query
  progress: when processing is consistently lower, the job is falling behind.

## Options when falling behind

1. Scale consumers up to the number of partitions.
2. Make each record cheaper (batch database writes, drop unused columns early).
3. Add partitions for the long term (see the partition keys note).
