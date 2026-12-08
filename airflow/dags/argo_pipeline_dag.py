"""Airflow DAG: schedule the ARGO pipeline (extract -> load warehouse -> dbt marts -> checks).

Why Airflow: it runs the steps in the right order, retries failures and keeps history,
instead of someone running scripts by hand. Mount the project folder at /opt/argo (or set ARGO_HOME).
"""
import os
import subprocess
import sys
from datetime import datetime, timedelta

from airflow import DAG
from airflow.exceptions import AirflowSkipException
from airflow.utils.trigger_rule import TriggerRule

try:  # Airflow 3 (standard provider)
    from airflow.providers.standard.operators.bash import BashOperator
    from airflow.providers.standard.operators.python import PythonOperator
except ImportError:  # Airflow 2
    from airflow.operators.bash import BashOperator
    from airflow.operators.python import PythonOperator

ARGO_HOME = os.environ.get("ARGO_HOME", "/opt/argo")  # folder with argo_phase1.py / argo_phase2.py
sys.path.insert(0, ARGO_HOME)

default_args = {"owner": "data-eng", "retries": 2, "retry_delay": timedelta(minutes=5)}


def extract_and_clean():
    import argo_phase1 as p1
    p1.main()  # downloads (cached) + writes data/processed/readings_clean.csv


def build_and_load():
    import argo_phase1 as p1
    import argo_phase2 as p2
    flat = p1.load_all()
    p2.ensure_database()
    # On SQL Server this drops/recreates the 5 tables: set ARGO_OVERWRITE=1 on the worker to allow it.
    p2.load(p2.get_engine(), p2.build_star(flat), overwrite=os.environ.get("ARGO_OVERWRITE") == "1")


def dbt_run_and_test():
    """Run the dbt models and tests (needs dbt-sqlserver + a reachable SQL Server).

    With ARGO_SKIP_DBT=1 the task ends in the "skipped" state (never a fake success),
    e.g. for a local SQLite test where there is no SQL Server for dbt to connect to."""
    if os.environ.get("ARGO_SKIP_DBT") == "1":
        raise AirflowSkipException("ARGO_SKIP_DBT=1: dbt targets SQL Server, so it is skipped in the SQLite test")
    subprocess.run(
        f"cd {ARGO_HOME}/dbt_ocean && dbt run --profiles-dir . && dbt test --profiles-dir .",
        shell=True, check=True)


def quality_check():
    """Fail the DAG when the fact table is empty or has orphan keys."""
    import argo_phase2 as p2
    from sqlalchemy import text
    with p2.get_engine().connect() as c:
        n = c.execute(text("SELECT COUNT(*) FROM FactOceanReadings")).scalar()
        orphans = c.execute(text(p2.CHECKS["Orphan check (must be 0)"])).scalar()
    assert n > 0, "fact table is empty"
    assert orphans == 0, f"{orphans} orphan fact rows"


with DAG(dag_id="argo_ocean_pipeline", default_args=default_args,
         start_date=datetime(2026, 1, 1), schedule="@weekly", catchup=False,
         tags=["argo", "oceans"]) as dag:
    t1 = PythonOperator(task_id="extract_and_clean", python_callable=extract_and_clean)
    t2 = PythonOperator(task_id="build_and_load_star_schema", python_callable=build_and_load)
    t3 = PythonOperator(task_id="dbt_run_and_test", python_callable=dbt_run_and_test)
    # NONE_FAILED: still run the checks when dbt was skipped (ARGO_SKIP_DBT=1), but never after a failure
    t4 = PythonOperator(task_id="quality_check", python_callable=quality_check,
                        trigger_rule=TriggerRule.NONE_FAILED)
    t1 >> t2 >> t3 >> t4
