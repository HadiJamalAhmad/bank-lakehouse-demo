"""The staged pipeline gives exactly the one-shot job's result, whatever the store.

Offline: MemoryStore stands in for Delta / Iceberg (same TableStore interface).
"""

import csv
import sys
from datetime import date
from decimal import Decimal
from pathlib import Path

import pytest

from bank_lakehouse.jobs.positions import FX, TRADES, positions, read_csv, write_csv
from bank_lakehouse.pipeline import QualityError, check, clean, land, publish, run_stage
from bank_lakehouse.stores import CatalogStore, MemoryStore

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "tools"))
from parity import compare  # noqa: E402


@pytest.fixture(scope="module")
def spark():
    from bank_lakehouse.spark import session

    s = session("tests-pipeline")
    yield s
    s.stop()


def write_raw(folder: Path, trades, fx) -> str:
    for name, rows, schema in (("trades.csv", trades, TRADES), ("fx_rates.csv", fx, FX)):
        with open(folder / name, "w", newline="") as fh:
            w = csv.writer(fh, lineterminator="\n")
            w.writerow(schema.fieldNames())
            w.writerows(rows)
    return str(folder)


def test_staged_pipeline_matches_the_one_shot_job(spark, tmp_path):
    from bank_lakehouse.generate import generate

    generate(tmp_path, n_trades=2000, seed=7)
    raw = str(tmp_path)
    store = MemoryStore()
    for stage in ("land", "clean", "check", "publish"):
        run_stage(stage, spark, store, raw)

    staged, direct = tmp_path / "staged.csv", tmp_path / "direct.csv"
    write_csv(store.read("business", "positions").orderBy("counterparty_id", "instrument_id"),
              str(staged))
    write_csv(positions(read_csv(spark, f"{raw}/trades.csv", TRADES),
                        read_csv(spark, f"{raw}/fx_rates.csv", FX)), str(direct))
    assert compare(str(direct), str(staged)) == []


def test_quality_check_stops_before_publish(spark, tmp_path):
    usd = ("T1", 1, date(2026, 1, 5), "CP001", "ISIN0001", "BUY", 10, Decimal("1.000"),
           "USD", "NEW")
    raw = write_raw(tmp_path, [usd], [])  # no USD rate at all
    store = MemoryStore()
    land(spark, store, raw)
    clean(spark, store)
    with pytest.raises(QualityError, match="1 trades have no FX rate"):
        check(spark, store)
    with pytest.raises(LookupError):
        store.read("business", "positions")


def test_quality_check_passes_on_clean_data(spark, tmp_path):
    chf = ("T1", 1, date(2026, 1, 5), "CP001", "ISIN0001", "BUY", 10, Decimal("1.000"),
           "CHF", "NEW")
    store = MemoryStore()
    land(spark, store, write_raw(tmp_path, [chf], []))
    clean(spark, store)
    check(spark, store)
    publish(spark, store)
    assert store.read("business", "positions").count() == 1


def test_reading_a_stage_that_never_ran_says_so():
    with pytest.raises(LookupError, match="run the earlier stage first"):
        MemoryStore().read("cleaned", "trades")


def test_catalog_store_names_and_formats():
    store = CatalogStore(spark=None, catalog="bank_lakehouse", fmt="delta")
    assert store.table("business", "positions") == "bank_lakehouse.business.positions"
    with pytest.raises(ValueError, match="unknown layer"):
        store.table("gold", "positions")
    with pytest.raises(ValueError, match="unsupported table format"):
        CatalogStore(spark=None, catalog="x", fmt="hudi")


def test_cli_rejects_a_single_stage_on_the_memory_backend(capsys):
    from bank_lakehouse.run import parse

    with pytest.raises(SystemExit):
        parse(["clean", "--backend", "memory"])
    assert "use the stage `all`" in capsys.readouterr().err
