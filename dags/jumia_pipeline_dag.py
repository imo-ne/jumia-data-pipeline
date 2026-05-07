from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta

default_args = {
    "owner": "imane",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="jumia_data_pipeline",
    default_args=default_args,
    description="Jumia scraping pipeline with MinIO and Medallion architecture",
    start_date=datetime(2026, 5, 5),
    schedule_interval="@hourly",
    catchup=False,
) as dag:

    scrape_jumia = BashOperator(
        task_id="scrape_jumia",
        bash_command="python /opt/airflow/scripts/Scraping-Bronze.py"
    )

    transform_medallion = BashOperator(
        task_id="transform_medallion",
        bash_command="python /opt/airflow/scripts/medallion-Silver-Gold.py"
    )

    load_datawarehouse = BashOperator(
        task_id="load_datawarehouse",
        bash_command="python /opt/airflow/scripts/load_to_warehouse.py"
    )

    scrape_jumia >> transform_medallion >> load_datawarehouse
