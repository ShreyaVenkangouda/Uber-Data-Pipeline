from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.utils.dates import days_ago
from datetime import timedelta

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=2),
}

with DAG(
    dag_id='kafka_produce_consume_dag',
    default_args=default_args,
    description='Automate Kafka Producer → Consumer → MinIO pipeline for Uber data',
    schedule_interval='@daily',  # can change to @hourly if needed
    start_date=days_ago(1),
    catchup=False,
    tags=['kafka', 'uber'],
) as dag:

    # 1️⃣ Run Kafka Producer
    produce_task = BashOperator(
        task_id='run_kafka_producer',
        bash_command='python /opt/airflow/kafka/producer.py'
    )

    # 2️⃣ Run Kafka Consumer
    consume_task = BashOperator(
        task_id='run_kafka_consumer',
        bash_command='python /opt/airflow/kafka/consumer_to_minio.py'
    )

    # Define task order
    produce_task >> consume_task
