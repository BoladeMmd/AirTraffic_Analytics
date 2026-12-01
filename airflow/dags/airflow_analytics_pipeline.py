from datetime import timedelta
import pendulum

from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator


SPARK_SUBMIT = (
    "spark-submit "
    "--master spark://spark-master:7077 "
    "--conf spark.driver.host=airflow-worker "
    "--conf spark.driver.bindAddress=0.0.0.0 "
    "--conf spark.executor.heartbeatInterval=60s "
    "--conf spark.network.timeout=600s"
)


with DAG(
    dag_id="airflow_analytics_pipeline",
    description="Pipeline Big Data des vols : Bronze, Silver et Gold",
    start_date=pendulum.datetime(2026, 11, 27, tz="UTC"),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(hours=6),
    default_args={
        "owner": "data-engineering",
        "retries": 1,
        "retry_delay": timedelta(minutes=5),
    },
    tags=["big-data", "spark", "hdfs", "bronze", "silver", "gold"],
) as dag:

    ingest_bronze = BashOperator(
        task_id="ingest_bronze",
        bash_command=(
            "set -euo pipefail && "
            f"{SPARK_SUBMIT} /opt/airflow/scripts/ingest_bronze.py"
        ),
        execution_timeout=timedelta(hours=2),
    )

    clean_silver = BashOperator(
        task_id="clean_silver",
        bash_command=(
            "set -euo pipefail && "
            f"{SPARK_SUBMIT} /opt/airflow/src/processing/clean_flights.py"
        ),
        execution_timeout=timedelta(hours=2),
    )

    build_gold = BashOperator(
        task_id="build_gold",
        bash_command=(
            "set -euo pipefail && "
            f"{SPARK_SUBMIT} /opt/airflow/src/processing/build_gold.py"
        ),
        execution_timeout=timedelta(hours=2),
    )

    validate_gold = BashOperator(
        task_id="validate_gold",
        bash_command=(
            "set -euo pipefail && "
            f"{SPARK_SUBMIT} /opt/airflow/scripts/validate_gold.py"
        ),
        execution_timeout=timedelta(hours=1),
    )

    ingest_bronze >> clean_silver >> build_gold >> validate_gold
