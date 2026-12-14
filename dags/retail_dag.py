
"""RetailStream scheduled Kafka-to-warehouse pipeline."""

from datetime import timedelta

import pendulum
from airflow.sdk import dag, task


@dag(
    dag_id="retail_sales_pipeline",
    description="Automated Retail Data Engineering Pipeline using Apache Kafka, PostgreSQL and SeaweedFS",
    schedule="*/2 * * * *",
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "retail-data-engineering",
        "retries": 2,
        "retry_delay": timedelta(seconds=30)
    },
    tags=[
        "retail",
        "kafka",
        "postgresql",
        "data-engineering",
        "etl",
        "seaweedfs"
    ],
)
def retail_sales_pipeline():

    # Task 1: Initialize Database
    @task(task_id="initialize_database")
    def initialize():
        from retail_pipeline.database import initialize_database

        initialize_database()

    # Task 2: Ingest Kafka Messages
    @task(task_id="ingest_kafka")
    def ingest():
        from retail_pipeline.consumer import ingest_kafka

        return ingest_kafka(max_messages=1000)

    # Task 3: Validate and Transform Data
    @task(task_id="validate_transform")
    def transform():
        from retail_pipeline.transformation import transform_data

        return transform_data(batch_size=1000)

    # Task 4: Aggregate Sales Data
    @task(task_id="aggregate_sales")
    def aggregate():
        from retail_pipeline.aggregation import aggregate_sales

        aggregate_sales()

    # Task 5: Data Quality Verification
    @task(task_id="check_quality")
    def quality():
        from retail_pipeline.quality import check_data_quality

        return check_data_quality()

    # Task 6: Generate CSV Reports
    @task(task_id="publish_reports")
    def publish():
        from retail_pipeline.reporting import publish_reports

        publish_reports()

    # Task 7: Upload Reports to SeaweedFS
    @task(task_id="upload_to_s3")
    def upload():
        from retail_pipeline.object_storage import upload_reports

        return upload_reports()

    # Task Execution Sequence
    (
        initialize()
        >> ingest()
        >> transform()
        >> aggregate()
        >> quality()
        >> publish()
        >> upload()
    )


retail_sales_pipeline()
