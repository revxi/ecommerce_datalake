from airflow import DAG
from airflow.providers.amazon.aws.operators.s3 import S3CreateObjectOperator
from datetime import datetime, timedelta

default_args = {
    'owner': 'reverie',
    'depends_on_past': False,
    'start_date': datetime(2026, 1, 1),
    'retries': 1
}

with DAG(
    'ecommerce_bronze_ingestion',
    default_args=default_args,
    schedule_interval='@daily',
    catchup=False
) as dag:

    # This task creates a dummy "raw_orders.json" directly in S3 for testing
    upload_raw_to_s3 = S3CreateObjectOperator(
        task_id='upload_to_bronze',
        s3_bucket='your-unique-bronze-bucket-name',
        s3_key='raw/orders/{{ ds }}/orders.json',
        data='{"order_id": 1, "amount": 100, "status": "shipped"}',
        replace=True,
        aws_conn_id='aws_default'
    )

    upload_raw_to_s3