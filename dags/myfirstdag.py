import sys
import os
from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta

# 1. Update the path to the internal Docker location
# We mapped ./scripts on your laptop to /opt/airflow/scripts in Docker
external_scripts_path = '/opt/airflow/scripts/'
if external_scripts_path not in sys.path:
    sys.path.insert(0, external_scripts_path)

# Import your function from firstpythonfile.py
try:
    from datacleaner import datacleaner
    from partitions import play_with_partitions
except ImportError as e:
    print(f"Error importing datacleaner: {e}")

# 2. Default arguments for the DAG
default_args = {
    'owner': 'airflow',
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# 3. DAG Definition
with DAG(
    dag_id='Learn_Airflow',
    default_args=default_args,
    description='Clean store sales CSV and load to MySQL',
    start_date=datetime(2026, 2, 5),
    schedule_interval=None,      # Manual trigger
    catchup=False,
    tags=['etl', 'mysql', 'docker']
) as dag:

    # Task 1: Clean the CSV and Push to MySQL
    # The 'datacleaner' function now handles both transformation and loading
    python_cleaning_task = PythonOperator(
        task_id='clean_and_load_to_mysql',
        python_callable=datacleaner
    )

    python_play_with_partitions_task = PythonOperator(
        task_id = 'play_with_partitions',
        python_callable = play_with_partitions
    )

    # In a more complex DAG, you would define dependencies here
    # e.g., task1 >> task2
    python_cleaning_task >> python_play_with_partitions_task