# Passing data between Airflow tasks

Each Airflow task may run on a different worker, so tasks cannot share memory.

## XCom

- Values returned by a TaskFlow task (`@task`) are stored as XComs in the
  metadata database and passed to downstream tasks.
- Keep them **small**: ids, paths, row counts, dates. Large XComs bloat the
  metadata database and slow the scheduler.

## Passing datasets

Write the data to shared storage (object store, staging table, shared volume)
and pass the **path** through XCom:

```python
@task
def extract(ds=None) -> str:
    path = f"/data/raw/orders/{ds}.csv"
    ...  # write file
    return path

@task
def load(path: str) -> int:
    ...
```

Include the logical date (`ds`) in the path so reruns overwrite their own
output and never another day's.

## Data-aware scheduling

Airflow datasets (`outlets=[Dataset("...")]` and `schedule=[Dataset("...")]`)
trigger a DAG when another DAG updates a dataset, instead of chaining DAGs with
sensors.
