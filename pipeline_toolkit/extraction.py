"""
EL (Extract & Load) functions for ETL pipelines in Airflow.

This module contains functions for full and incremental loads
from PostgreSQL source to warehouse via S3 staging.
"""

from airflow.providers.postgres.hooks.postgres import PostgresHook
import datetime
import tempfile
import csv
import os
import boto3
from boto3.s3.transfer import TransferConfig
import gzip
from typing import Dict

from pipeline_toolkit.schema_manager import (
    get_create_sql,
    get_select_sql,
    get_redshift_column_order,
    calc_chunk_size
)


def _clear_s3_prefix(bucket: str, prefix: str):
    """Delete all objects under S3 prefix"""
    s3 = boto3.client("s3")
    paginator = s3.get_paginator("list_objects_v2")
    to_delete = {"Objects": [], "Quiet": True}

    for page in paginator.paginate(Bucket=bucket, Prefix=prefix.rstrip("/") + "/"):
        if "Contents" not in page:
            continue
        for obj in page["Contents"]:
            to_delete["Objects"].append({"Key": obj["Key"]})
            # Delete in batches of 1000
            if len(to_delete["Objects"]) == 1000:
                s3.delete_objects(Bucket=bucket, Delete=to_delete)
                to_delete["Objects"].clear()

    if to_delete["Objects"]:
        s3.delete_objects(Bucket=bucket, Delete=to_delete)


# ============================================================================
# FULL LOAD FUNCTIONS
# ============================================================================

def drop_table(table_destination):
    """
    Drops table from warehouse.

    Args:
        table_destination: Target table to drop

    Returns:
        Status dict
    """
    try:
        pg_hook = PostgresHook(postgres_conn_id="warehouse_conn")

        sql_drop = f"DROP TABLE IF EXISTS {table_destination} CASCADE;"
        pg_hook.run(sql_drop)

        print(f"[{datetime.datetime.now()}] Table {table_destination} dropped successfully")
        return {"status": "success", "action": "dropped"}

    except Exception as e:
        print(f"[{datetime.datetime.now()}] Error dropping table: {str(e)}")
        raise


def create_table_if_not_exists(table_name, table_destination):
    """
    Creates table in warehouse if it doesn't exist.

    Uses schema definition from CSV config.

    Args:
        table_name: Source table name (for schema lookup)
        table_destination: Target table name

    Returns:
        Status dict
    """
    try:
        pg_hook = PostgresHook(postgres_conn_id="warehouse_conn")

        create_sql = get_create_sql(table_name)
        create_sql = create_sql.replace('{table_destino}', table_destination)

        pg_hook.run(create_sql)
        print(f"[{datetime.datetime.now()}] Table {table_destination} verified/created")

        return {"status": "success", "table": table_destination}

    except Exception as e:
        print(f"[{datetime.datetime.now()}] Error creating table: {str(e)}")
        raise


def extract_upload_full(table_name, s3_bucket, s3_key, parameter=""):
    """
    Extracts data from source DB, compresses, and uploads to S3.

    Features:
    - Chunked processing (memory efficient)
    - GZIP compression (level 4)
    - Detailed performance logging

    Args:
        table_name: Source table name
        s3_bucket: S3 bucket name
        s3_key: S3 object key
        parameter: Optional SQL parameter (e.g., WHERE clause)

    Returns:
        Status dict with row count
    """

    CHUNK_SIZE = calc_chunk_size(table_name)

    conn = None
    cursor = None
    temp_csv_path = None

    try:
        t0 = datetime.datetime.now()

        hook = PostgresHook(postgres_conn_id="source_conn")
        conn = hook.get_conn()
        cursor = conn.cursor()

        sql = f"{get_select_sql(table_name)} {parameter}"
        cursor.execute(sql)

        print(f"[{datetime.datetime.now()}] Query execution time: {(datetime.datetime.now()-t0).total_seconds()}s")

        # Generate compressed CSV
        t_csv = datetime.datetime.now()
        total_rows = 0
        chunk_count = 0

        tmp = tempfile.NamedTemporaryFile(delete=False, suffix='.csv.gz')
        with gzip.open(tmp.name, "wt", newline="", encoding="utf-8", compresslevel=4) as gz:
            writer = csv.writer(gz)

            # Process in chunks instead of loading all rows at once
            first_chunk = True
            while True:
                t_chunk = datetime.datetime.now()

                rows = cursor.fetchmany(CHUNK_SIZE)
                if not rows:
                    break

                # Write header only on first chunk
                if first_chunk:
                    cols = [desc[0] for desc in cursor.description]
                    writer.writerow(cols)
                    first_chunk = False

                # Write chunk rows
                for row in rows:
                    writer.writerow(row)

                chunk_count += 1
                total_rows += len(rows)

                # Calculate chunk metrics
                chunk_time = (datetime.datetime.now() - t_chunk).total_seconds()
                total_time = (datetime.datetime.now() - t_csv).total_seconds()
                avg_time_per_chunk = total_time / chunk_count
                speed = len(rows) / chunk_time

                print(f"[{datetime.datetime.now()}] Chunk #{chunk_count} | "
                      f"Rows: {len(rows):,} | "
                      f"Total: {total_rows:,} | "
                      f"Chunk time: {chunk_time:.2f}s | "
                      f"Avg time: {avg_time_per_chunk:.2f}s/chunk | "
                      f"Speed: {speed:,.2f} rows/s"
                )

            temp_csv_path = tmp.name

        # CSV generation metrics
        total_csv_time = (datetime.datetime.now()-t_csv).total_seconds()
        avg_speed = total_rows / total_csv_time

        print(f"[{datetime.datetime.now()}] Total CSV generation time: {total_csv_time:.2f}s")
        print(f"[{datetime.datetime.now()}] Total records processed: {total_rows:,}")
        print(f"[{datetime.datetime.now()}] Total chunks: {chunk_count}")
        print(f"[{datetime.datetime.now()}] Average speed: {avg_speed:,.2f} rows/s")

        # Upload to S3
        t_s3 = datetime.datetime.now()
        s3 = boto3.client('s3')
        s3.upload_file(temp_csv_path, s3_bucket, s3_key)
        print(f"[{datetime.datetime.now()}] S3 upload time: {(datetime.datetime.now()-t_s3).total_seconds()}s")

        return {"status": "success", "rows_processed": total_rows}

    except Exception as e:
        print(f"[{datetime.datetime.now()}] Extraction error: {str(e)}")
        raise

    finally:
        if cursor:
            cursor.close()
        if conn:
            conn.close()

        if temp_csv_path and os.path.exists(temp_csv_path):
            os.remove(temp_csv_path)
            print(f"[{datetime.datetime.now()}] Temporary file removed")


def copy_from_s3(table_destination, s3_bucket, s3_key, warehouse_iam_role, column_order):
    """
    Executes COPY command from S3 to warehouse and cleans up S3.

    Args:
        table_destination: Target table
        s3_bucket: S3 bucket
        s3_key: S3 object key
        warehouse_iam_role: IAM role for COPY command
        column_order: Column order for COPY

    Returns:
        Status dict
    """

    t0 = datetime.datetime.now()

    pg_hook = PostgresHook(postgres_conn_id="warehouse_conn")

    copy_sql = f"""
        COPY {table_destination}({column_order})
        FROM 's3://{s3_bucket}/{s3_key}'
        IAM_ROLE '{warehouse_iam_role}'
        DELIMITER ','
        QUOTE '"'
        GZIP
        IGNOREHEADER 1
        CSV
        NULL AS ''
        BLANKSASNULL
        TIMEFORMAT 'YYYY-MM-DD HH24:MI:SS'
        ACCEPTINVCHARS
        TRUNCATECOLUMNS
        MAXERROR 100
        COMPUPDATE OFF
        STATUPDATE OFF;
    """

    pg_hook.run(copy_sql)
    print(f"[{datetime.datetime.now()}] COPY time: {(datetime.datetime.now()-t0).total_seconds()}s")

    # Delete from S3 after successful COPY
    t_del = datetime.datetime.now()
    s3 = boto3.client('s3')
    s3.delete_object(Bucket=s3_bucket, Key=s3_key)
    print(f"[{datetime.datetime.now()}] S3 delete time: {(datetime.datetime.now()-t_del).total_seconds()}s")

    return {"status": "success"}


# ============================================================================
# INCREMENTAL LOAD FUNCTIONS
# ============================================================================

def compute_window_start(window_days):
    """
    Calculates incremental window start date.

    Args:
        window_days: Number of days to look back

    Returns:
        ISO formatted date string
    """
    import pendulum
    start_date = pendulum.now("UTC").date() - datetime.timedelta(days=window_days)
    window_start = start_date.isoformat()

    print(f"[{datetime.datetime.now()}] Window: last {window_days} days (>= {window_start})")

    return window_start


def extract_upload_incremental(table_name, s3_bucket, s3_key, partition_column, window_start_iso):
    """
    Extracts incremental data from source and uploads to S3.

    Only extracts rows where partition_column >= window_start_iso.

    Args:
        table_name: Source table name
        s3_bucket: S3 bucket
        s3_key: S3 object key
        partition_column: Column to filter on (e.g., "created_at")
        window_start_iso: Start date in ISO format

    Returns:
        Payload dict with row count and metadata
    """

    conn = None
    cursor = None
    temp_csv_path = None

    try:
        t0 = datetime.datetime.now()

        hook = PostgresHook(postgres_conn_id="source_conn")
        conn = hook.get_conn()
        cursor = conn.cursor()

        # Build incremental SQL with WHERE clause
        sql = f"{get_select_sql(table_name)} WHERE CAST({partition_column} AS DATE) >= CAST('{window_start_iso}' AS DATE)"

        cursor.execute(sql)

        print(f"[{datetime.datetime.now()}] Filter: {partition_column} >= {window_start_iso}")
        print(f"[{datetime.datetime.now()}] Query time: {(datetime.datetime.now()-t0).total_seconds():.2f}s")

        t_fetch = datetime.datetime.now()

        # Extract columns and data
        cols = [desc[0] for desc in cursor.description]
        rows = cursor.fetchall()

        print(f"[{datetime.datetime.now()}] Fetch time: {(datetime.datetime.now()-t_fetch).total_seconds():.2f}s")

        t_write = datetime.datetime.now()

        # Generate compressed CSV
        tmp = tempfile.NamedTemporaryFile(delete=False, suffix=".csv.gz")
        with gzip.open(tmp.name, "wt", newline="", encoding="utf-8", compresslevel=2) as gz:
            writer = csv.writer(gz)
            writer.writerow(cols)
            writer.writerows(rows)

        temp_csv_path = tmp.name

        print(f"[{datetime.datetime.now()}] CSV generation time: {(datetime.datetime.now()-t_write).total_seconds():.2f}s")

        # Upload to S3
        t_s3 = datetime.datetime.now()
        s3 = boto3.client("s3")
        s3.upload_file(temp_csv_path, s3_bucket, s3_key)
        print(f"[{datetime.datetime.now()}] S3 upload time: {(datetime.datetime.now()-t_s3).total_seconds():.2f}s")

        # Check S3 file size
        head = s3.head_object(Bucket=s3_bucket, Key=s3_key)
        s3_bytes = head["ContentLength"]

        print(f"[{datetime.datetime.now()}] Records: {len(rows):,} | S3 size: {s3_bytes:,} bytes")

        return {
            "status": "success",
            "rowcount": len(rows),
            "s3_bytes": s3_bytes,
            "window_start": window_start_iso
        }

    except Exception as e:
        print(f"[{datetime.datetime.now()}] Incremental extraction error: {str(e)}")
        raise

    finally:
        if cursor:
            cursor.close()
        if conn:
            conn.close()
        if temp_csv_path and os.path.exists(temp_csv_path):
            os.remove(temp_csv_path)


def delete_and_copy_incremental(
    table_name,
    table_destination,
    s3_bucket,
    s3_key,
    warehouse_iam_role,
    partition_column,
    payload,
    s3_min_bytes=64
):
    """
    Atomically deletes old window and COPYs new incremental data.

    Uses BEGIN/COMMIT transaction for atomicity.

    Args:
        table_name: Source table name
        table_destination: Target table
        s3_bucket: S3 bucket
        s3_key: S3 object key
        warehouse_iam_role: IAM role for COPY
        partition_column: Partition column
        payload: Payload from extract task
        s3_min_bytes: Minimum S3 file size (safety check)

    Returns:
        Status dict
    """

    from pipeline_toolkit.schema_manager import get_create_sql, get_redshift_column_order

    try:
        # Extract metadata from payload
        rowcount = payload["rowcount"]
        s3_bytes = payload["s3_bytes"]
        window_start_iso = payload["window_start"]

        # Safety: prevent DELETE if S3 file is suspiciously small
        if s3_bytes <= s3_min_bytes:
            raise ValueError(
                f"Safety check failed: S3 file too small ({s3_bytes} bytes). "
                "Aborting DELETE+COPY."
            )

        t0 = datetime.datetime.now()

        pg_hook = PostgresHook(postgres_conn_id="warehouse_conn")

        # Ensure table exists
        create_sql = get_create_sql(table_name)
        create_sql = create_sql.replace('{table_destino}', table_destination)
        pg_hook.run(create_sql)

        # Get column order
        column_order = get_redshift_column_order(table_name)

        # Atomic DELETE + COPY
        sql = f"""
        BEGIN;

        DELETE FROM {table_destination}
        WHERE {partition_column} >= CAST('{window_start_iso}' AS DATE);

        COPY {table_destination}({column_order})
        FROM 's3://{s3_bucket}/{s3_key}'
        IAM_ROLE '{warehouse_iam_role}'
        DELIMITER ','
        QUOTE '"'
        GZIP
        IGNOREHEADER 1
        CSV
        NULL AS ''
        BLANKSASNULL
        TIMEFORMAT 'YYYY-MM-DD HH24:MI:SS'
        ACCEPTINVCHARS
        TRUNCATECOLUMNS
        MAXERROR 100
        COMPUPDATE OFF
        STATUPDATE OFF;

        COMMIT;
        """

        pg_hook.run(sql)

        print(f"[{datetime.datetime.now()}] DELETE+COPY: {rowcount:,} rows | Time: {(datetime.datetime.now()-t0).total_seconds():.2f}s")

        # Delete from S3
        s3 = boto3.client('s3')
        s3.delete_object(Bucket=s3_bucket, Key=s3_key)
        print(f"[{datetime.datetime.now()}] S3 file removed")

        return {"status": "success", "rows_processed": rowcount}

    except Exception as e:
        print(f"[{datetime.datetime.now()}] DELETE+COPY error: {str(e)}")
        raise
