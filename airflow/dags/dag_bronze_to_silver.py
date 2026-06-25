from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta

default_args = {
    "owner": "sentinel-ai",
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
}

with DAG(
    dag_id="dag_bronze_to_silver",
    default_args=default_args,
    schedule_interval="*/5 * * * *",  # a cada 5 minutos
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["sentinel-ai", "fluxo2"],
) as dag:

    rodar_job = BashOperator(
        task_id="rodar_bronze_to_silver",
        bash_command=(
            "spark-submit --master spark://spark-master:7077 "
            "/opt/airflow/spark_jobs/fluxo2_bronze_to_silver.py"
        ),
    )
