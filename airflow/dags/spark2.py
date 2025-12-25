from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.standard.operators.bash import BashOperator

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2025, 10, 10),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='spark_job_v2',
    default_args=default_args,
    catchup=False,
) as dag:

    run_spark = BashOperator(
        task_id='run_spark_app_v2',
        bash_command="""
        export PYSPARK_PYTHON=/home/airflow/.local/bin/python
        export PYSPARK_DRIVER_PYTHON=/home/airflow/.local/bin/python

        spark-submit /opt/airflow/dags/job2.py
        """
    )