# Plan: run the lakehouse on Databricks

Status: planned, not started (written 2026-12-01).

## Goal

Run the PySpark position job on Databricks, store each layer as a Delta table, and prove with
the existing parity test that the result is still identical to the legacy C# job: **0 differences**.

The project already has its proof (308 of 2,399 positions off by one cent with `round()`,
0 with `bround()`). This step shows that the same proof holds on a managed lakehouse platform.

## Scope and honesty

- Platform: **Databricks Free Edition** (free, serverless compute only, small quotas).
- This is a personal project, not production experience. Say so in the README, the results
  page and any post.
- No claim about scale or performance: Free Edition compute is small and shared.
- Data stays synthetic (`generate.py`).

## Decision (2026-12-01)

Databricks (Delta + Jobs) comes first; **Iceberg + Airflow stay as a later portable version
of the same pipeline**. The code is structured for that swap: see [ARCHITECTURE.md](ARCHITECTURE.md).
The stages, the `bank-lakehouse` entry point and `databricks.yml` already exist; what remains
below is running them on a real workspace.

## Steps

### 1. Workspace setup
- Create a Free Edition workspace.
- In Unity Catalog: catalog `bank_lakehouse`, schemas `raw`, `cleaned`, `business`.
- A Unity Catalog volume `bank_lakehouse.raw.landing` for the generated CSV files.

### 2. Land the raw data
- Generate the data locally: `uv run python -m bank_lakehouse.generate data/raw --trades 20000`.
- Upload `trades.csv` and `fx_rates.csv` to `/Volumes/bank_lakehouse/raw/landing/`.

### 3. Delta layers (medallion)
- `raw.trades`, `raw.fx_rates`: CSV loaded as-is with the explicit schemas of `positions.py`
  (`FAILFAST`, no schema inference).
- `cleaned.trades`: latest version of each trade, cancelled trades dropped (`latest_active`).
- `business.positions`: CHF notional with the as-of FX rate, `bround` to the cent, aggregated per
  counterparty and instrument (same functions as the local job).
- Reuse the functions of `src/bank_lakehouse/jobs/positions.py`; do not copy the business rules
  into a notebook. Only the reading and writing change (Volume paths in, Delta tables out).

### 4. Time travel
- Rerun the load with an amended trade, then show `DESCRIBE HISTORY business.positions` and
  `SELECT ... VERSION AS OF n`: the earlier position is still there.

### 5. Orchestration
- A Databricks Job with three tasks: raw, then cleaned, then business.
- A data quality task before `business`: row counts, no null keys, no missing FX rate.
  A failed check stops the job (same idea as the old step 4).
- Keep the job definition in the repo (Databricks Asset Bundle, `databricks.yml`) so it is
  reviewable and reproducible, not only clicked in the UI.

### 6. Parity on Databricks
- Export `business.positions` to CSV.
- Run the existing check locally against the legacy C# output:
  `uv run python tools/parity.py out/legacy_positions.csv out/databricks_positions.csv`
- Expected: **0 differences**. Commit the report.

### 7. Publish the result
- README: a "Step 2 (done): Databricks" section with the commands and the parity result.
- Results page (`site/`): add the Databricks run and the parity report.
- No secrets in git: the Databricks host and token stay in a local `.env` / CLI profile.

## Proof for the video

Every claim shown with its evidence on screen:

| Claim | Proof on screen |
|---|---|
| The pipeline runs on Databricks | The Job run, all tasks green |
| Layers are Delta tables in Unity Catalog | Catalog Explorer: `raw`, `cleaned`, `business` |
| Time travel works | `DESCRIBE HISTORY` and a `VERSION AS OF` query |
| Same result as the legacy C# job | Parity report: `0 differences` |
| The rounding bug was real | Before/after: 308 positions off by one cent, then 0 |

## Done when

- The Job runs end to end on Free Edition.
- The parity report on the Databricks output shows 0 differences and is committed.
- The README and the results page show it, labelled as a personal project.
- `pytest` still passes locally and in CI (CI does not call Databricks).
