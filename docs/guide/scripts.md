# `scripts/`

Guide to the `scripts/` directory: 7 file(s).
Descriptions come from each file's docstring or header comment.

| File | Description |
|---|---|
| `bootstrap_env.sh` | Creates a local .env from .env.example with freshly generated secrets. |
| `create_topics.sh` | Creates the Kafka topics of the e-commerce domain. |
| `health_check.sh` | Verifies that every running service of the stack actually answers. |
| `init_metastore.py` | ============================================================================= One-shot Hive Metastore bootstrap |
| `minio_init.sh` | Creates the lakehouse bucket and its medallion prefixes. |
| `reset_data.sh` | Wipe the DATA, keep the infrastructure. |
| `smoke_test_delta.py` | ============================================================================= Phase 1 smoke test — proves the whole storage stack is wired correctly |
