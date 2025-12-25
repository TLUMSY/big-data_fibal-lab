dag
from datetime import datetime, timedelta
from airflow import DAG
#from airflow.providers.standard.operators.bash import Bash0perator
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2025, month=10, day=10),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='spark_job',
    default_args=default_args,
    catchup=False,
)    \
        as dag:
        # submit_spark_test = Bash0perator(
        #     task_id='run_spark_job',
        #     bash_command='spark-submit /opt/airflow/dags/job.py',
        # )
        spark_task = SparkSubmitOperator(
            task_id='run_spark_app',
            application='/opt/airflow/dags/job.py',
            conn_id='spark_default',
            verbose=True
        )

SparkSubmitOperator
# submit_spark_test