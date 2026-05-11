from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta

# Default arguments for the tasks
default_args = {
    'owner': 'mostafa',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# The DAG definition
dag = DAG(
    'student_health_etl_pipeline',
    default_args=default_args,
    description='Automated Student Health ETL Pipeline (YARN Master)',
    # Every 2 minutes - ensure jobs finish within this window
    schedule_interval='*/2 * * * *',
    start_date=datetime(2026, 5, 7),
    catchup=False,
    max_active_runs=1
)

# Corrected Global options for Spark using the 'resourcemanager' container name
YARN_OPTS = (
    "--master yarn "
    "--deploy-mode client "
    "--conf spark.hadoop.yarn.resourcemanager.hostname=resourcemanager "
    "--conf spark.hadoop.yarn.resourcemanager.address=resourcemanager:8032 "
    "--conf spark.hadoop.fs.defaultFS=hdfs://hadoop-namenode:9000 "
    "--driver-memory 512M "
    "--executor-memory 512M "
    "--executor-cores 1 "
)

# 0. Simulation Phase
simulation_phase = BashOperator(
    task_id='simulation_phase',
    bash_command='python3 /opt/airflow/scripts/simulation_phase.py',
    dag=dag,
)

# 1. Bronze Phase
brone_phase = BashOperator(
    task_id='bronze_phase',
    bash_command=(
        # Step A: Loop through CSVs in Spark container and pipe them to NameNode's HDFS
        'for file in /opt/airflow/data/landing_zone/*.csv; do '
        '  filename=$(basename "$file"); '
        '  docker exec -i spark-jupyter cat "$file" | '
        '  docker exec -i hadoop-namenode hdfs dfs -put -f - "/tmp/landing/$filename"; '
        'done && '
        # Step B: Run the Spark job on YARN
        f'docker exec -i spark-jupyter spark-submit {YARN_OPTS} /opt/airflow/scripts/bronze_phase.py'
    ),
    dag=dag,
)

# 2. Gold Phase
gold_phase = BashOperator(
    task_id='gold_phase',
    bash_command=f'docker exec -i spark-jupyter spark-submit {YARN_OPTS} /opt/airflow/scripts/gold_phase.py',
    dag=dag,
)

# 3. Load Phase
load_phase = BashOperator(
    task_id='load_phase',
    bash_command=(
        f"docker exec -i spark-jupyter spark-submit {YARN_OPTS} "
        "--jars /opt/spark/jars/snowflake-jdbc-3.14.4.jar,"
        "/opt/spark/jars/spark-snowflake_2.12-2.12.0-spark_3.4.jar "
        "/opt/airflow/scripts/load_phase.py"
    ),
    dag=dag,
)

# 4. Clean Up
final_phase = BashOperator(
    task_id='final_phase',
    bash_command='rm -f /opt/airflow/data/landing_zone/*.csv',
    dag=dag,
)

# Set dependencies
simulation_phase >> brone_phase >> gold_phase >> load_phase >> final_phase