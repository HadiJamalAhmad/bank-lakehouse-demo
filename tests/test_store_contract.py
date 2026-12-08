"""The TableStore contract: every backend behaves the same way behind read / write / history.

Two lanes, because Spark takes its configuration once per process:
- `memory` runs in the normal suite (`uv run pytest -q`).
- `iceberg` runs in its own process (`uv run pytest -q -m iceberg`), with a real Iceberg
  catalog in a temporary warehouse. CI runs both lanes (.github/workflows/ci.yml).
  On Windows, Spark's file writes need Hadoop's native helpers, so this lane is a CI lane.
- `databricks` (Delta in Unity Catalog) needs a workspace: the same CatalogStore class,
  with only the table format and the history query differing. The Iceberg lane covers
  that class.

The rules, checked once per backend:
1. What is written is what is read back.
2. A second write replaces the table; it does not append.
3. A table that was never written raises LookupError ("run the earlier stage first").
4. An unknown layer is a ValueError, on read and on write.
5. History is an optional capability: a store either returns one row per version, or
   raises NotImplementedError. It never returns something that looks like history.
"""

from __future__ import annotations

import uuid

import pytest

from bank_lakehouse.backends import open_backend

ROWS_1 = [(1, "EUR", 100.0), (2, "USD", 250.5)]
ROWS_2 = [(3, "CHF", 75.25)]


def frame(spark, data):
    """Built in Spark SQL, on the JVM side: an in-memory createDataFrame crashes Spark's
    Python workers on Windows (see test_positions.run)."""
    values = ", ".join(f"({i}, '{c}', CAST({a} AS DOUBLE))" for i, c, a in data)
    return spark.sql(f"SELECT * FROM VALUES {values} AS t(trade_id, ccy, amount)")


LANES = ["memory", pytest.param("iceberg", marks=pytest.mark.iceberg)]


@pytest.fixture(scope="module", params=LANES)
def backend(request, tmp_path_factory):
    if request.param == "iceberg":
        warehouse = tmp_path_factory.mktemp("warehouse")
        spark, store = open_backend("iceberg", catalog="contract", warehouse=str(warehouse))
    else:
        spark, store = open_backend("memory")
    return request.param, spark, store


def table_name() -> str:
    return f"t_{uuid.uuid4().hex[:8]}"  # one table per test: the Iceberg catalog is shared


def rows(df) -> list[tuple]:
    return sorted(tuple(r) for r in df.collect())


def test_1_what_is_written_is_read_back(backend):
    _, spark, store = backend
    name = table_name()
    store.write("cleaned", name, frame(spark, ROWS_1))
    assert rows(store.read("cleaned", name)) == ROWS_1


def test_2_a_second_write_replaces_the_table(backend):
    _, spark, store = backend
    name = table_name()
    store.write("business", name, frame(spark, ROWS_1))
    store.write("business", name, frame(spark, ROWS_2))
    assert rows(store.read("business", name)) == ROWS_2


def test_3_a_table_never_written_says_which_stage_to_run(backend):
    _, _, store = backend
    with pytest.raises(LookupError, match="run the earlier stage first"):
        store.read("cleaned", table_name())


def test_4_an_unknown_layer_is_refused(backend):
    _, spark, store = backend
    with pytest.raises(ValueError, match="unknown layer"):
        store.write("gold", table_name(), frame(spark, ROWS_1))
    with pytest.raises(ValueError, match="unknown layer"):
        store.read("gold", table_name())


def test_5_history_works_or_is_refused_out_loud(backend):
    _, spark, store = backend
    name = table_name()
    store.write("raw", name, frame(spark, ROWS_1))
    store.write("raw", name, frame(spark, ROWS_2))
    try:
        history = store.history("raw", name)
    except NotImplementedError:
        return  # MemoryStore keeps no versions, and says so
    assert history.count() >= 2, "each write must be a version (time travel shows earlier runs)"
