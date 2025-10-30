from airflow import DAG
from airflow.providers.databricks.operators.databricks import DatabricksRunNowOperator
from datetime import datetime, timedelta


default_args = {
    'owner': 'blackgeek'
}

with DAG('databricks_dag',
          schedule=timedelta(minutes=10),
          start_date = datetime(2025,10,8),
         default_args=default_args,
         catchup = False
) as dag:
    oppr_run_now = DatabricksRunNowOperator(
        task_id = 'run_now',
        databricks_conn_id = 'databricks_default',
        job_id = 55458199299080
    )