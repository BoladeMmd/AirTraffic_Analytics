import pendulum
from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator

with DAG(dag_id="test_celery_jwt", start_date=pendulum.datetime(2026, 11, 28, tz="UTC"), schedule=None, catchup=False, tags=["diagnostic", "celery", "jwt"]) as dag:
    test_worker = BashOperator(task_id="test_worker", bash_command='echo "Celery JWT OK"')
