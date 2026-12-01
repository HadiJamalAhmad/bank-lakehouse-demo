"""The one place that knows each platform: how to get a SparkSession and a TableStore.

    memory      local Spark, tables in memory (tests; `run all` in one process only)
    databricks  the workspace's Spark session, Delta tables in Unity Catalog
    iceberg     local Spark with Apache Iceberg, a file-based catalog under a warehouse
                folder (the portable version, orchestrated by Airflow)

Adding a platform = one entry here; the pipeline and the orchestrators do not change.
"""

import os

from pyspark.sql import SparkSession

from bank_lakehouse.stores import CatalogStore, MemoryStore, TableStore

BACKENDS = ("memory", "databricks", "iceberg")

# Iceberg runtime matching pyspark 4.0 / Scala 2.13. Override if you change Spark.
ICEBERG_PACKAGE = os.environ.get(
    "BANK_LAKEHOUSE_ICEBERG_PACKAGE", "org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:1.10.0")


def open_backend(name: str, *, catalog: str | None = None,
                 warehouse: str | None = None) -> tuple[SparkSession, TableStore]:
    if name == "memory":
        from bank_lakehouse.spark import session

        return session("bank-lakehouse"), MemoryStore()
    if name == "databricks":
        # On Databricks (job or notebook) the session already exists; getOrCreate returns it.
        spark = SparkSession.builder.getOrCreate()
        return spark, CatalogStore(spark, catalog or "bank_lakehouse", "delta")
    if name == "iceberg":
        from bank_lakehouse.spark import session

        cat = catalog or "lake"
        wh = warehouse or os.environ.get("BANK_LAKEHOUSE_WAREHOUSE", "warehouse")
        spark = session("bank-lakehouse", extra={
            "spark.jars.packages": ICEBERG_PACKAGE,
            "spark.sql.extensions":
                "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
            f"spark.sql.catalog.{cat}": "org.apache.iceberg.spark.SparkCatalog",
            f"spark.sql.catalog.{cat}.type": "hadoop",
            f"spark.sql.catalog.{cat}.warehouse": wh,
        })
        return spark, CatalogStore(spark, cat, "iceberg")
    raise ValueError(f"unknown backend {name!r}, expected one of {BACKENDS}")
