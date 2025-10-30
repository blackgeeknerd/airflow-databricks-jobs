from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta
import textwrap

with DAG(
    "bash2_trial",
    default_args={
        'owner': 'blackgeek',
        'depends_on_past': False,
        'retries': 1,
        'retry_delay': timedelta(minutes=5),
    },
    description="A simple bash task",
    schedule=timedelta(minutes=10),
    start_date=datetime(2025, 10, 8),
    catchup=False,
    tags=["ExampleBash"]
) as dag:

    t1 = BashOperator(
        task_id="print_date",
        bash_command="date",
    )

    t2 = BashOperator(
        task_id="sleep",
        depends_on_past=False,
        bash_command="sleep 5",
    )

    templated_command = textwrap.dedent(
        """
        {% for i in range(5) %}
            echo "{{ ds }}"
            echo "{{ macros.ds_add(ds, 7) }}"
        {% endfor %}
        """
    )

    t3 = BashOperator(
        task_id="templated",
        depends_on_past=False,
        bash_command=templated_command
    )

    t1 >> [t2, t3]
