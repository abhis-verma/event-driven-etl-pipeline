import sys
import os
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.filesystem import FileSensor
from datetime import datetime, timedelta

external_scripts_path = '/opt/airflow/scripts/'
if external_scripts_path not in sys.path:
    sys.path.insert(0, external_scripts_path)

try:
    from datacleaner import datacleaner
    from partitions import play_with_partitions
except ImportError as e:
    print(f"Error importing scripts: {e}")

default_args = {
    'owner': 'airflow',
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='Learn_Airflow',
    default_args=default_args,
    description='Clean store sales CSV and load to MySQL',
    start_date=datetime(2026, 2, 5),
    schedule_interval='@daily',
    catchup=False,
    tags=['etl', 'mysql', 'docker']
) as dag:

    wait_for_file = FileSensor(
        task_id='wait_for_file',
        filepath='/opt/airflow/data/raw/raw_store_transactions.csv',
        fs_conn_id='fs_default',
        poke_interval=30,
        timeout=600,
        mode='poke'
    )

    python_cleaning_task = PythonOperator(
        task_id='clean_and_load_to_mysql',
        python_callable=datacleaner
    )

    python_play_with_partitions_task = PythonOperator(
        task_id='play_with_partitions',
        python_callable=play_with_partitions
    )

    wait_for_file >> python_cleaning_task >> python_play_with_partitions_task