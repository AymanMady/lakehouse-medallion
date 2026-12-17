# Engineering notes

Short reference notes on the data-engineering practices applied (or worth
applying) in this project. Each note is self-contained.

- [PostgreSQL indexing](postgres-indexing.md) — when indexes help analytical workloads
- [Glossary](glossary.md) — terms used across the documentation
- [dbt tests](dbt-tests.md) — generic, singular and unit tests and where to put them
- [Data retention](data-retention.md) — how long each layer keeps data
- [Kafka partition keys](kafka-partition-keys.md) — choosing the message key decides ordering and load balance
- [Data quality dimensions](data-quality-dimensions.md) — what to test and how
- [Late-arriving data](late-arriving-data.md) — event time, watermarks and corrections
- [Null handling](null-handling.md) — the traps of missing values in SQL
- [Delivery semantics](delivery-semantics.md) — at-most-once, at-least-once and exactly-once
- [Retries and backoff](retries-and-backoff.md) — recovering from transient failures
- [Spark join strategies](spark-join-strategies.md) — broadcast, sort-merge and shuffle hash joins
- [Deduplication](deduplication.md) — removing duplicates deterministically
- [SQL style guide](sql-style-guide.md) — conventions for readable queries
- [Time zones](timezones.md) — storing and converting timestamps correctly
- [Testing data pipelines](testing-data-pipelines.md) — unit, integration and data tests
- [Star schema vs one big table](star-schema-vs-obt.md) — choosing a model for analytics
- [Logging in pipelines](logging-in-pipelines.md) — logs that help at 3 a.m.
- [Pinning dependencies](pinning-dependencies.md) — reproducible environments for pipelines
- [Development datasets](development-datasets.md) — realistic data for local work without production data
- [Backpressure](backpressure.md) — what happens when consumers cannot keep up
- [The small files problem](small-files.md) — why thousands of tiny files slow everything down
- [dbt model layering](dbt-model-layers.md) — staging, intermediate and marts and what belongs in each
- [Naming conventions](naming-conventions.md) — tables, columns and files
- [Passing data between Airflow tasks](airflow-task-data.md) — XCom carries references, storage carries data
- [Backfills](backfills.md) — how to reprocess a historical date range safely
