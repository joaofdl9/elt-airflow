"""
ELT Pipeline: PostgreSQL (Source) → S3 → PostgreSQL (Warehouse)
Dynamic DAG generation for scheduled full-load ingestion
"""

import pendulum
from airflow import DAG
from airflow.decorators import task
from airflow.providers.postgres.hooks.postgres import PostgresHook

from config.tables import TABLES_FULL_AUTO
from config.schedules import DAILY, TAGS
from pipeline_toolkit.schema_manager import get_redshift_column_order
from pipeline_toolkit.extraction import (
    drop_table,
    create_table_if_not_exists,
    extract_upload_full,
    copy_from_s3
)

# Configuration
SOURCE_SYSTEM = "erp_source"
LOAD_TYPE = "full"
SCHEDULE = DAILY
TARGET = "prod"
S3_BUCKET = "demo-data-pipeline"
WAREHOUSE_IAM_ROLE = "arn:aws:iam::XXXXXXXXXXXX:role/DataPipelineRole"

def create_dag(table_name):
    """
    Creates an automated full-load DAG for a given table.

    Runs daily at 1 AM to refresh entire table with latest data.

    Flow:
    1. Drop existing table
    2. Create table with schema
    3. Extract from source → compress → upload to S3
    4. COPY from S3 → warehouse and cleanup S3

    Args:
        table_name: Name of the table to ingest

    Returns:
        DAG object registered in Airflow
    """
    table_destination = f"raw.{table_name}"
    s3_key = f"staging/{table_name}_temp.csv.gz"
    column_order = get_redshift_column_order(table_name)

    with DAG(
        f'el_{SOURCE_SYSTEM}_{table_name}_full',
        start_date=pendulum.datetime(2025, 1, 1, tz="UTC"),
        schedule_interval=SCHEDULE,
        catchup=False,
        tags=[SOURCE_SYSTEM, LOAD_TYPE, TAGS[SCHEDULE], TARGET]
    ) as dag:

        @task()
        def drop():
            """Drop existing table for full refresh"""
            return drop_table(table_destination)

        @task()
        def create():
            """Create table if not exists using schema config"""
            return create_table_if_not_exists(table_name, table_destination)

        @task()
        def extract():
            """Extract from source DB and upload to S3"""
            return extract_upload_full(
                table_name,
                S3_BUCKET,
                s3_key
            )

        @task()
        def copy():
            """COPY from S3 to warehouse and cleanup"""
            return copy_from_s3(
                table_destination,
                S3_BUCKET,
                s3_key,
                WAREHOUSE_IAM_ROLE,
                column_order
            )

        # Dependencies: drop → create → extract → copy
        drop() >> create() >> extract() >> copy()

    return dag

# Generate and register DAGs with Airflow scheduler
for table in TABLES_FULL_AUTO:
    globals()[f"dag_{table}"] = create_dag(table)
