from airflow import DAG
from airflow.providers.ssh.operators.ssh import SSHOperator
from datetime import datetime

# Base command: go to the project folder and activate the Conda environment
# Constants:
PROJECT_DIR = "/Users/mauroapple/Documents/Data Engineer/nyc-taxi-pipeline"
CONDA_SETUP = f"cd '{PROJECT_DIR}' && export JAVA_HOME=/opt/homebrew/opt/openjdk@17 && source /opt/anaconda3/etc/profile.d/conda.sh && conda activate base" 

with DAG(
    dag_id="pipeline_nyc_taxi",
    start_date=datetime(2024, 1, 1),
    schedule="@daily",
    catchup=False,
    tags=["nyc-taxi", "pipeline"],
) as dag:
    
    ingest = SSHOperator(
        task_id="ingest_bronze",
        ssh_conn_id="ssh_mac",
        command=f"{CONDA_SETUP} && python src/ingestion/ingest_bronze.py --year 2024 --months 1 2 3",
        cmd_timeout=None,
    )

    silver = SSHOperator(
        task_id="transform_silver",
        ssh_conn_id="ssh_mac",
        command=f"{CONDA_SETUP} && python src/transformations/transform_silver.py --year 2024 --months 1 2 3",
        cmd_timeout=None,
    )

    gold = SSHOperator(
        task_id="transform_gold",
        ssh_conn_id="ssh_mac",
        command=f"{CONDA_SETUP} && python src/transformations/transform_gold.py --year 2024 --months 1 2 3",
        cmd_timeout=None,
    )

    load_mysql = SSHOperator(
        task_id="load_mysql",
        ssh_conn_id="ssh_mac",
        command=f"{CONDA_SETUP} && python src/load/load_metrics.py --year 2024 --months 1 2 3",
        cmd_timeout=None,
    )

    ingest >> silver >> gold >> load_mysql
