"""Airflow version of the pipeline: the same four stages as databricks.yml, on Iceberg.

Each task runs the package's single entry point in a subprocess:

    bank-lakehouse <stage> --backend iceberg --warehouse $BANK_LAKEHOUSE_WAREHOUSE

so Airflow only orders the stages and retries them; the business rules stay in the
package. A failed quality check exits with code 1, the `check` task fails and
`publish` never runs. Install the package (`pip install .[spark]`) in the Airflow
environment and set BANK_LAKEHOUSE_RAW and BANK_LAKEHOUSE_WAREHOUSE.

Status: written as the portable variant, not yet run on an Airflow instance.
"""

import os
from datetime import datetime

from airflow import DAG
from airflow.operators.bash import BashOperator

RAW = os.environ.get("BANK_LAKEHOUSE_RAW", "/opt/bank-lakehouse/data/raw")
WAREHOUSE = os.environ.get("BANK_LAKEHOUSE_WAREHOUSE", "/opt/bank-lakehouse/warehouse")
COMMON = f"--backend iceberg --warehouse {WAREHOUSE}"

with DAG(
    dag_id="bank_lakehouse",
    start_date=datetime(2026, 12, 1),
    schedule=None,  # triggered by hand, like the Databricks job
    catchup=False,
    tags=["bank-lakehouse", "iceberg"],
) as dag:
    land = BashOperator(task_id="land", bash_command=f"bank-lakehouse land {COMMON} --raw {RAW}")
    clean = BashOperator(task_id="clean", bash_command=f"bank-lakehouse clean {COMMON}")
    check = BashOperator(task_id="check", bash_command=f"bank-lakehouse check {COMMON}")
    publish = BashOperator(
        task_id="publish",
        bash_command=f"bank-lakehouse publish {COMMON} --export {RAW}/iceberg_positions.csv",
    )
    land >> clean >> check >> publish
