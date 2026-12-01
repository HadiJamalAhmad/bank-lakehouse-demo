# Architecture: one pipeline, swappable platforms

The business rules are written once. The platform (where tables live, what runs the steps)
is chosen at run time with `--backend`.

```
                 Databricks Job (databricks.yml)      Airflow DAG (orchestration/airflow/)
                              \                         /
                    each task: bank-lakehouse <stage> --backend <name>     (run.py)
                                          |
             pipeline.py   land -> clean -> check -> publish     (no platform code)
                 |                                   |
       jobs/positions.py  business rules       stores.py  TableStore interface
       (latest version, cancellations,            |-- MemoryStore     tests, local `all`
        as-of FX, bround, aggregation)             '-- CatalogStore    delta | iceberg
                                                         |
                       backends.py  which Spark session + which store for each platform
```

| Layer | File | Knows about |
|---|---|---|
| Business rules | `jobs/positions.py` | Spark DataFrames only |
| Pipeline stages | `pipeline.py` | rules + a `TableStore`; no platform names |
| Storage | `stores.py` | table formats: Delta, Iceberg, or memory |
| Platform wiring | `backends.py` | Spark session and catalog per platform |
| Entry point | `run.py` (`bank-lakehouse`) | arguments, exit codes |
| Orchestration | `databricks.yml`, `orchestration/airflow/dags/` | order of the stages only |

## The two platforms

| | Databricks | Portable version |
|---|---|---|
| Backend | `--backend databricks` | `--backend iceberg` |
| Tables | Delta, Unity Catalog `bank_lakehouse.<layer>.<table>` | Apache Iceberg, catalog `lake` in a warehouse folder |
| Orchestrator | Databricks Job (Asset Bundle) | Airflow DAG |
| Time travel | `DESCRIBE HISTORY`, `VERSION AS OF` | `<table>.snapshots`, `VERSION AS OF` |
| Raw files | volume `/Volumes/bank_lakehouse/raw/landing` | local folder `data/raw` |

Both run the same wheel and the same four stages. The swap is the `--backend` value and the
orchestrator file; no line of `pipeline.py` or `positions.py` changes.

## Rules that keep the swap honest

- `pipeline.py` and `jobs/positions.py` never import a platform (no `databricks`, no `iceberg`,
  no `airflow`).
- Orchestrators contain no business logic: each task is one `bank-lakehouse <stage>` call.
- A stage that fails (quality check included) exits with code 1, so both orchestrators stop
  the downstream tasks the same way.
- Proof of equivalence: `tests/test_pipeline.py` checks that the staged pipeline gives exactly
  the one-shot job's output, and `tools/parity.py` compares any backend's export with the
  legacy C# job.

## Adding a platform

Add one branch to `backends.open_backend` (a Spark session and a store). If the table format
is new, add its time-travel query to `CatalogStore.HISTORY`. Then write the orchestrator file.

## Status (2026-12-01)

| Part | State |
|---|---|
| Rules, stages, memory backend, CLI | built and tested offline; parity with the C# job: 0 differences on 2,399 positions |
| Databricks backend + `databricks.yml` | written, not yet deployed (see `DATABRICKS-PLAN.md`) |
| Iceberg backend + Airflow DAG | written, not yet run (needs the Iceberg runtime jar and an Airflow instance) |
