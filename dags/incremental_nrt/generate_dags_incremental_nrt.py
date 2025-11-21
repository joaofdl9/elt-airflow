"""
ELT Pipeline: PostgreSQL (Source) → S3 → PostgreSQL (Warehouse)
Dynamic DAG generation for near real-time incremental loads
"""

import pendulum
from airflow.decorators import dag, task

from config.tables import TABLES_INCREMENTAL_NRT
from config.schedules import NRT, TAGS
from pipeline_toolkit.schema_manager import get_partition_info
from pipeline_toolkit.extraction import (
    compute_window_start,
    extract_upload_incremental,
    delete_and_copy_incremental
)

# Configuration
SOURCE_SYSTEM = "erp_source"
LOAD_TYPE = "incremental_nrt"
SCHEDULE = NRT
TARGET = "prod"
S3_BUCKET = "demo-data-pipeline"
WAREHOUSE_IAM_ROLE = "arn:aws:iam::XXXXXXXXXXXX:role/DataPipelineRole"

def create_dag(table_name):
    """
    Creates a near real-time incremental DAG for a given table.

    Runs every 5 minutes during business hours (7 AM - 6 PM).
    Only processes data from last N days (configured per table).

    Flow:
    1. Calculate time window (e.g., last 60 days)
    2. Extract incremental data → compress → upload to S3
    3. DELETE old window + COPY new data atomically

    Args:
        table_name: Name of the table to ingest

    Returns:
        DAG object registered in Airflow
    """

    # Fetch partition configuration for this table
    partition_info = get_partition_info(table_name)
    partition_column = partition_info['partition_column']
    window_days = partition_info['nrt_window_days']

    table_destination = f"raw.{table_name}"
    s3_key = f"staging/{table_name}_{LOAD_TYPE}_temp.csv.gz"

    @dag(
        dag_id=f"el_{SOURCE_SYSTEM}_{table_name}_{LOAD_TYPE}",
        description="Incremental ELT with near real-time refresh",
        schedule_interval=SCHEDULE,
        start_date=pendulum.datetime(2025, 1, 1, tz="UTC"),
        catchup=False,
        max_active_runs=1,
        tags=[SOURCE_SYSTEM, LOAD_TYPE, table_name, TAGS[SCHEDULE], f"{window_days}_days", TARGET]
    )
    def pipeline():
        """
        Incremental pipeline with 3 steps:
        1. Calculate window (last N days)
        2. Extract incremental data from source
        3. Delete old window + COPY new data
        """

        @task()
        def calc_window():
            """Calculate window start date based on configured days"""
            return compute_window_start(window_days)

        @task()
        def extract(window_start: str):
            """Extract incremental data from source DB"""
            return extract_upload_incremental(
                table_name=table_name,
                s3_bucket=S3_BUCKET,
                s3_key=s3_key,
                partition_column=partition_column,
                window_start_iso=window_start
            )

        @task()
        def delete_copy(payload: dict):
            """Atomically delete old window and COPY new data"""
            return delete_and_copy_incremental(
                table_name=table_name,
                table_destination=table_destination,
                s3_bucket=S3_BUCKET,
                s3_key=s3_key,
                warehouse_iam_role=WAREHOUSE_IAM_ROLE,
                partition_column=partition_column,
                payload=payload
            )

        # Pipeline flow
        window = calc_window()
        payload = extract(window)
        delete_copy(payload)

    return pipeline()

# Generate and register DAGs with Airflow scheduler
for table in TABLES_INCREMENTAL_NRT:
    globals()[f"dag_{table}"] = create_dag(table)
