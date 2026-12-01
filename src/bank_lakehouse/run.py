"""The single entry point every orchestrator calls.

    bank-lakehouse <stage|all> --backend <memory|databricks|iceberg> [--raw DIR]
                   [--catalog NAME] [--warehouse DIR] [--export CSV]

    stage   land | clean | check | publish, or `all` to run them in order
    export  after the run, write business.positions to CSV in the legacy job's exact
            format, so tools/parity.py can compare it with the C# output

Exit code 0 on success, 1 when a stage fails (a failed quality check included), so a
Databricks Job task or an Airflow task fails and the downstream tasks do not run.

Examples
    bank-lakehouse all --backend memory --raw data/raw --export out/pipeline_positions.csv
    bank-lakehouse land --backend iceberg --raw data/raw --warehouse warehouse
    bank-lakehouse publish --backend databricks --catalog bank_lakehouse
"""

import argparse
import sys

from bank_lakehouse.backends import BACKENDS, open_backend
from bank_lakehouse.pipeline import STAGES, run_stage


def parse(argv: list[str]) -> argparse.Namespace:
    p = argparse.ArgumentParser(prog="bank-lakehouse")
    p.add_argument("stage", choices=(*STAGES, "all"))
    p.add_argument("--backend", choices=BACKENDS, required=True)
    p.add_argument("--raw", help="folder holding trades.csv and fx_rates.csv (land stage)")
    p.add_argument("--catalog", help="catalog name (databricks: bank_lakehouse, iceberg: lake)")
    p.add_argument("--warehouse", help="Iceberg warehouse folder (iceberg backend)")
    p.add_argument("--export", help="write business.positions to this CSV after the run")
    args = p.parse_args(argv)
    if args.backend == "memory" and args.stage != "all":
        p.error("the memory backend keeps nothing between runs: use the stage `all`")
    return args


def main(argv: list[str] | None = None) -> int:
    args = parse(sys.argv[1:] if argv is None else argv)
    spark, store = open_backend(args.backend, catalog=args.catalog, warehouse=args.warehouse)
    stages = STAGES if args.stage == "all" else (args.stage,)
    stage = "export"
    try:
        for stage in stages:
            run_stage(stage, spark, store, args.raw)
            print(f"{stage}: ok ({args.backend})")
        if args.export:
            from bank_lakehouse.jobs.positions import write_csv

            stage = "export"
            df = store.read("business", "positions").orderBy("counterparty_id", "instrument_id")
            print(f"{write_csv(df, args.export)} positions written to {args.export}")
    except Exception as exc:  # one clear line for the orchestrator's log, then fail the task
        print(f"{stage}: FAILED: {exc}", file=sys.stderr)
        return 1
    finally:
        if args.backend != "databricks":  # never stop the shared session of a workspace
            spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
