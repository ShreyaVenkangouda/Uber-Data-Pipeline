from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.email import EmailOperator  # ✅ import this

# ---------------------------------------------------------
# DEFAULT ARGUMENTS
# ---------------------------------------------------------
default_args = {
    'owner': 'shreyapatil',
    'depends_on_past': False,
    'email': ['shreyavpatil6666@gmail.com'],  # recipient
    'email_on_failure': True,   # ❌ send on failure only
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
    'start_date': datetime(2025, 1, 1),
}

# ---------------------------------------------------------
# DEFINE DAG
# ---------------------------------------------------------
with DAG(
    dag_id='uber_pipeline_dag',
    default_args=default_args,
    description='ETL pipeline for Uber trips using Kafka, MinIO, Spark & Snowflake',
    schedule_interval='@daily',
    catchup=False,
    tags=['uber', 'pipeline', 'etl']
) as dag:

    # ---------------------------------------------------------
    # 1️⃣ PRODUCE TO KAFKA
    # ---------------------------------------------------------
    produce = BashOperator(
        task_id='produce_to_kafka',
        bash_command='python /opt/airflow/kafka/producer.py',
    )

    # ---------------------------------------------------------
    # 2️⃣ CONSUME FROM KAFKA TO MINIO
    # ---------------------------------------------------------
    consume = BashOperator(
        task_id='consume_to_minio',
        bash_command='python /opt/airflow/kafka/consumer_to_minio.py',
    )

    # ---------------------------------------------------------
    # 3️⃣ TRANSFORM DATA USING SPARK
    # ---------------------------------------------------------
    transform = BashOperator(
        task_id='spark_transform',
        bash_command=(
            'spark-submit '
            '--master spark://spark-master:7077 '
            '--deploy-mode client '
            '--jars /opt/airflow/spark/jars/hadoop-aws-3.3.4.jar,'
            '/opt/airflow/spark/jars/aws-java-sdk-bundle-1.12.262.jar '
            '/opt/airflow/spark/transform_trips.py'
        ),
    )

    # ---------------------------------------------------------
    # 4️⃣ LOAD TRANSFORMED DATA INTO SNOWFLAKE
    # ---------------------------------------------------------
    load_sf = BashOperator(
        task_id='load_to_snowflake',
        bash_command='python /opt/airflow/snowflake/load_to_snowflake.py',
    )

    # ---------------------------------------------------------
    # ✅ 5️⃣ SUCCESS EMAIL NOTIFICATION
    # ---------------------------------------------------------
    notify_success = EmailOperator(
        task_id='notify_success',
        to='shreyavpatil6666@gmail.com',
        subject='✅ Uber Pipeline Completed Successfully!',
        html_content="""
        <h3>Uber ETL Pipeline Status: SUCCESS ✅</h3>
        <p>All tasks in <b>uber_pipeline_dag</b> completed successfully.</p>
        <ul>
            <li>📤 Kafka → MinIO → Snowflake pipeline executed</li>
            <li>🕒 Run Date: {{ ds }}</li>
        </ul>
        <p>– Airflow</p>
        """,
    )

    # ---------------------------------------------------------
    # TASK DEPENDENCIES
    # ---------------------------------------------------------
    produce >> consume >> transform >> load_sf >> notify_success
