from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta

default_args = {
    "owner": "sentinel-ai",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="dag_atualizar_perfil_servidor",
    default_args=default_args,
    schedule_interval="0 * * * *",  # a cada hora
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["sentinel-ai", "fluxo1", "fonte-de-contexto"],
) as dag:

    rodar_job = BashOperator(
        task_id="rodar_atualizar_perfil",
        bash_command=(
            "spark-submit --master spark://spark-master:7077 "
            "/opt/airflow/spark_jobs/atualizar_perfil_servidor.py"
        ),
    )
