from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from datetime import datetime
import os

#define default  dags
default_args = {
    'owner' : 'blakgeek',
    'start_date': datetime(2025,10,1),
    'retries': 1,
}

#define the dags
with DAG('full_pipeline',
        default_args=default_args,
        schedule ='@daily',
        catchup=False) as dag:

    file_path_prefix='/home/blackgeek/airflow/tmp'

    #python function to create file
    def create_file():
        file_path=f'{file_path_prefix}/drop.txt'
        with open(file_path, 'w') as f:
            f.write('this is a test file created by python.')
        return file_path

    #task 1: create a file using PythonOperator
    create_file_task = PythonOperator(
        task_id = 'create_file',
        python_callable=create_file
    )


    #task 2: move the file  to another location using BasHOperator
    move_file_task = BashOperator(
        task_id='move_file',
        bash_command=f'mv{file_path_prefix}/drop.txt {file_path_prefix}/destination/drop.txt',
    )

    #set the task dependencies
    create_file_task >> move_file_task
            
