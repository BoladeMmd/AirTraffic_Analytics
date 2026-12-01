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
    dag_id="validate_existing_gold",
    description="Validation des tables Gold existantes sans modification des données",
    start_date=pendulum.datetime(2026, 11, 28, tz="UTC"),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "data-engineering",
        "retries": 0,
    },
    tags=["validation", "spark", "gold"],
) as dag:

    validate_gold = BashOperator(
        task_id="validate_gold",
        bash_command=(
            "set -euo pipefail && "
            f"{SPARK_SUBMIT} /opt/airflow/scripts/validate_gold.py"
        ),
        execution_timeout=timedelta(hours=1),
    )
