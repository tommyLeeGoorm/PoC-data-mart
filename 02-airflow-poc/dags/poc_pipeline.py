from datetime import datetime

from airflow import DAG
from airflow.operators.bash import BashOperator

with DAG(
    dag_id="poc_pipeline",
    schedule="@daily",
    start_date=datetime(2026, 8, 1),
    catchup=False,
    default_args={"retries": 0},
) as dag:
    extract_pay_logs = BashOperator(
        task_id="extract_pay_logs",
        bash_command="cd /opt/airflow && python -m extract.extract_pay_logs",
    )

    extract_products = BashOperator(
        task_id="extract_products",
        bash_command="cd /opt/airflow && python -m extract.extract_products",
    )

    transform = BashOperator(
        task_id="transform",
        bash_command="cd /opt/airflow && python -m transform.run_transform",
    )

    reconcile = BashOperator(
        task_id="reconcile",
        bash_command="cd /opt/airflow && python -m reconcile.reconcile",
    )

    extract_pay_logs >> extract_products >> transform >> reconcile
