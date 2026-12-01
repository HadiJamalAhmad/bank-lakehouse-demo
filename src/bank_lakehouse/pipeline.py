"""The pipeline, written once: four stages that only know a SparkSession and a TableStore.

    land     CSV files (local folder or a Databricks volume) -> raw.trades, raw.fx_rates
    clean    raw.trades -> cleaned.trades (latest version of each trade, cancelled dropped)
    check    data quality on cleaned.trades and raw.fx_rates; any failure stops the run
    publish  cleaned.trades + raw.fx_rates -> business.positions

Databricks Jobs and Airflow both call these stages through `bank_lakehouse.run`;
neither contains business logic, so the platform can change without touching the rules.
"""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from bank_lakehouse.jobs.positions import FX, TRADES, aggregate, latest_active, read_csv
from bank_lakehouse.stores import TableStore

STAGES = ("land", "clean", "check", "publish")


class QualityError(RuntimeError):
    pass


def land(spark: SparkSession, store: TableStore, raw_dir: str) -> None:
    raw_dir = raw_dir.rstrip("/")
    store.write("raw", "trades", read_csv(spark, f"{raw_dir}/trades.csv", TRADES))
    store.write("raw", "fx_rates", read_csv(spark, f"{raw_dir}/fx_rates.csv", FX))


def clean(spark: SparkSession, store: TableStore) -> None:
    store.write("cleaned", "trades", latest_active(store.read("raw", "trades")))


def quality_failures(trades: DataFrame, fx: DataFrame) -> list[str]:
    """Every rule that does not hold, as a readable sentence. Empty list = clean."""
    failures = []
    if trades.limit(1).count() == 0:
        failures.append("cleaned.trades is empty")
    keys = ("trade_id", "counterparty_id", "instrument_id", "trade_date", "currency")
    nulls = trades.where(" OR ".join(f"{k} IS NULL" for k in keys)).count()
    if nulls:
        failures.append(f"{nulls} trades with a null key column")
    dup = trades.groupBy("trade_id").count().where("count > 1").count()
    if dup:
        failures.append(f"{dup} trade_id values appear more than once")
    t, r = trades.alias("t"), fx.alias("r")
    unpriced = (t.where(F.col("t.currency") != "CHF")
                .join(r, (F.col("t.currency") == F.col("r.currency"))
                      & (F.col("r.rate_date") <= F.col("t.trade_date")), "left_anti")
                .count())
    if unpriced:
        failures.append(f"{unpriced} trades have no FX rate on or before their trade date")
    return failures


def check(spark: SparkSession, store: TableStore) -> None:
    failures = quality_failures(store.read("cleaned", "trades"), store.read("raw", "fx_rates"))
    if failures:
        raise QualityError("data quality failed: " + "; ".join(failures))


def publish(spark: SparkSession, store: TableStore) -> None:
    store.write("business", "positions",
                aggregate(store.read("cleaned", "trades"), store.read("raw", "fx_rates")))


def run_stage(stage: str, spark: SparkSession, store: TableStore, raw_dir: str | None) -> None:
    if stage == "land":
        if not raw_dir:
            raise ValueError("land needs the folder of the raw CSV files (--raw)")
        land(spark, store, raw_dir)
    elif stage == "clean":
        clean(spark, store)
    elif stage == "check":
        check(spark, store)
    elif stage == "publish":
        publish(spark, store)
    else:
        raise ValueError(f"unknown stage {stage!r}, expected one of {STAGES}")
