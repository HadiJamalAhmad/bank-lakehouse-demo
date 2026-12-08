"""Where the lakehouse layers live. The pipeline only talks to a TableStore.

    MemoryStore   tests and single-process local runs: DataFrames kept in a dict
    CatalogStore  any Spark catalog: Delta on Databricks (Unity Catalog),
                  Iceberg on a local or REST catalog. Only the table format and
                  the time-travel query differ between the two.

A table is addressed by (layer, name): layer is raw / cleaned / business.
"""

from typing import Protocol

from pyspark.sql import DataFrame, SparkSession

LAYERS = ("raw", "cleaned", "business")


def missing(layer: str, name: str) -> LookupError:
    """Every store raises this for a table that was never written."""
    return LookupError(f"no table {layer}.{name}: run the earlier stage first")


class TableStore(Protocol):
    def read(self, layer: str, name: str) -> DataFrame: ...
    def write(self, layer: str, name: str, df: DataFrame) -> None: ...
    def history(self, layer: str, name: str) -> DataFrame:
        """One row per version, oldest first. A store that keeps no versions raises
        NotImplementedError: an optional capability is refused out loud, never faked."""
        ...


class MemoryStore:
    """No files, no catalog: the swap point used by the offline tests."""

    def __init__(self) -> None:
        self.tables: dict[tuple[str, str], DataFrame] = {}

    def read(self, layer: str, name: str) -> DataFrame:
        if layer not in LAYERS:
            raise ValueError(f"unknown layer {layer!r}")
        try:
            return self.tables[(layer, name)]
        except KeyError:
            raise missing(layer, name) from None

    def write(self, layer: str, name: str, df: DataFrame) -> None:
        if layer not in LAYERS:
            raise ValueError(f"unknown layer {layer!r}")
        self.tables[(layer, name)] = df

    def history(self, layer: str, name: str) -> DataFrame:
        raise NotImplementedError("MemoryStore keeps no versions")


class CatalogStore:
    """Tables `<catalog>.<layer>.<name>` written in `fmt` ("delta" or "iceberg")."""

    HISTORY = {
        "delta": "DESCRIBE HISTORY {t}",
        "iceberg": "SELECT * FROM {t}.snapshots ORDER BY committed_at",
    }

    def __init__(self, spark: SparkSession, catalog: str, fmt: str) -> None:
        if fmt not in self.HISTORY:
            raise ValueError(f"unsupported table format {fmt!r}")
        self.spark, self.catalog, self.fmt = spark, catalog, fmt
        self._namespaces: set[str] = set()

    def table(self, layer: str, name: str) -> str:
        if layer not in LAYERS:
            raise ValueError(f"unknown layer {layer!r}")
        return f"{self.catalog}.{layer}.{name}"

    def read(self, layer: str, name: str) -> DataFrame:
        table = self.table(layer, name)
        # Same error as MemoryStore (tests/test_store_contract.py), not Spark's own
        # AnalysisException: the pipeline's message does not depend on the platform.
        if not self.spark.catalog.tableExists(table):
            raise missing(layer, name)
        return self.spark.table(table)

    def write(self, layer: str, name: str, df: DataFrame) -> None:
        if layer not in self._namespaces:
            self.spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {self.catalog}.{layer}")
            self._namespaces.add(layer)
        # createOrReplace keeps the table's history: each run is a new version
        # (Delta) or snapshot (Iceberg), so time travel shows earlier runs.
        df.writeTo(self.table(layer, name)).using(self.fmt).createOrReplace()

    def history(self, layer: str, name: str) -> DataFrame:
        return self.spark.sql(self.HISTORY[self.fmt].format(t=self.table(layer, name)))
