"""
Transformation functions for analytical data pipelines.

Contains utilities for creating/managing transformations in the data warehouse.
"""

from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.exceptions import AirflowException
from airflow.sensors.external_task import ExternalTaskSensor
from datetime import timedelta
from typing import List, Dict
import logging
import time

from pipeline_toolkit.schema_manager import load_sql

logger = logging.getLogger(__name__)


# ============================================================================
# TASK GROUP UTILITIES
# ============================================================================

def create_dag_sensors(
    dependencies: List[Dict[str, str]],
    timeout: int = 600,
    poke_interval: int = 30
) -> List[ExternalTaskSensor]:
    """
    Creates ExternalTaskSensors for DAG dependencies.

    Args:
        dependencies: List of dicts with dag_id and task_id
        timeout: Maximum wait time (seconds)
        poke_interval: Interval between checks (seconds)

    Returns:
        List of ExternalTaskSensor objects

    Example:
        deps = [
            {"dag_id": "el_orders_nrt", "task_id": "delete_copy"},
            {"dag_id": "el_products_nrt", "task_id": "delete_copy"},
        ]

        sensors = create_dag_sensors(deps)
    """
    logger.info("=" * 80)
    logger.info("🔍 CREATING DEPENDENCY SENSORS")
    logger.info("=" * 80)

    if not dependencies:
        logger.warning("⚠️ No dependencies configured - DAG will execute without waiting")
        return []

    logger.info(f"📋 Total dependencies: {len(dependencies)}")

    sensors = []

    for i, dep in enumerate(dependencies, 1):
        # Extract short DAG name for task_id
        dag_name = dep['dag_id'].replace('el_', '').replace('_nrt', '').replace('_full', '')

        logger.info(f"\n{'─' * 80}")
        logger.info(f"🔗 Dependency {i}/{len(dependencies)}")
        logger.info(f"{'─' * 80}")
        logger.info(f"   Sensor ID:      wait_{dag_name}")
        logger.info(f"   External DAG:   {dep['dag_id']}")
        logger.info(f"   External Task:  {dep['task_id']}")
        logger.info(f"   Timeout:        {timeout}s ({timeout/60:.1f} min)")
        logger.info(f"   Poke Interval:  {poke_interval}s")

        sensor = ExternalTaskSensor(
            task_id=f'wait_{dag_name}',
            external_dag_id=dep['dag_id'],
            external_task_id=dep['task_id'],
            execution_delta=timedelta(minutes=0),
            timeout=timeout,
            poke_interval=poke_interval,
            mode='poke'
        )

        sensors.append(sensor)
        logger.info(f"   ✓ Sensor created successfully")

    logger.info(f"\n{'=' * 80}")
    logger.info(f"✅ {len(sensors)} sensors created and ready")
    logger.info(f"{'=' * 80}\n")

    return sensors


# ============================================================================
# TABLE MANAGEMENT
# ============================================================================

def create_table_if_not_exist(
    table_name: str,
    table_destination: str,
    conn_id: str = "warehouse_conn"
) -> dict:
    """
    Creates table if it doesn't exist using CREATE TABLE AS SELECT.

    Types are inferred automatically by the warehouse.

    Args:
        table_name: Source table for SELECT query
        table_destination: Destination table name
        conn_id: Airflow connection ID

    Returns:
        Dict with creation status
    """
    pg = PostgresHook(postgres_conn_id=conn_id)

    # Check if table already exists
    exists = pg.get_first(f"""
        SELECT COUNT(*)
        FROM information_schema.tables
        WHERE table_schema || '.' || table_name = '{table_destination}'
    """)[0]

    if exists:
        logger.info(f"✓ Table {table_destination} already exists")
        return {"created": False, "method": "already_exists"}

    # Create via SELECT
    logger.info(f"📝 Creating {table_destination} via SELECT...")

    script = load_sql(f"select_{table_name}")
    pg.run(f"CREATE TABLE {table_destination} AS\n{script}\nLIMIT 0")

    logger.info(f"✓ Table {table_destination} created empty (types inferred)")

    return {"created": True}


def truncate_table(
    table_destination: str,
    conn_id: str = "warehouse_conn"
) -> int:
    """
    Truncates table (removes all data).

    Args:
        table_destination: Table to truncate
        conn_id: Airflow connection ID

    Returns:
        Number of rows deleted
    """

    pg = PostgresHook(postgres_conn_id=conn_id)
    count = pg.get_first(f"SELECT COUNT(*) FROM {table_destination}")[0]

    pg.run(f"TRUNCATE TABLE {table_destination};")

    logger.info(f"✓ {count:,} records removed from {table_destination}")

    return count


# ============================================================================
# TRANSFORMATIONS
# ============================================================================

def transform_and_load(
    table_name: str,
    table_destination: str,
    conn_id: str = "warehouse_conn"
) -> dict:
    """
    Executes transformation SQL and inserts into destination table.

    Args:
        table_name: Name of SQL file (without .sql extension)
        table_destination: Destination table
        conn_id: Airflow connection ID

    Returns:
        Dict with execution metrics
    """

    pg = PostgresHook(postgres_conn_id=conn_id)
    script = load_sql(f"select_{table_name}")

    start = time.time()
    conn = None
    cursor = None

    try:
        conn = pg.get_conn()
        cursor = conn.cursor()
        cursor.execute(f"INSERT INTO {table_destination}\n{script}")
        rows = cursor.rowcount
        conn.commit()

        duration = time.time() - start
        rows_per_sec = round(rows / duration) if duration > 0 else 0

        logger.info(
            f"✓ {rows:,} rows inserted into {table_destination} "
            f"({duration:.1f}s | {rows_per_sec:,} rows/s)"
        )

        return {
            "rows": rows,
            "duration_seconds": round(duration, 2),
            "rows_per_second": rows_per_sec,
            "skipped": False
        }

    finally:
        if cursor:
            cursor.close()
        if conn:
            conn.close()


def validate_results(
    table_destination: str,
    min_records: int = 1,
    conn_id: str = "warehouse_conn"
) -> int:
    """
    Validates that table has minimum number of records.

    Args:
        table_destination: Table to validate
        min_records: Minimum expected records
        conn_id: Airflow connection ID

    Returns:
        Total record count

    Raises:
        AirflowException if validation fails
    """
    pg = PostgresHook(postgres_conn_id=conn_id)
    total = pg.get_first(f"SELECT COUNT(*) FROM {table_destination}")[0]

    if total < min_records:
        raise AirflowException(
            f"❌ Validation failed! Expected >= {min_records:,}, found: {total:,}"
        )

    logger.info(f"✓ Validation OK: {total:,} records in {table_destination}")
    return total
