"""
DAG: analytics_pipeline_nrt
Purpose: Automated near real-time pipeline for analytics transformations
Source: Dynamic configuration based on CSV dependencies
"""

from __future__ import annotations
import pandas as pd
import importlib
import pendulum
from datetime import timedelta
from airflow.decorators import dag, task
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.utils.trigger_rule import TriggerRule
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.utils.task_group import TaskGroup
from airflow.operators.empty import EmptyOperator
from pathlib import Path

from config.schedules import NRT, TAGS

# ============================================================================
# UTILITY FUNCTIONS
# ============================================================================

def _get_or_create_group(group_path: str, cache: dict) -> TaskGroup:
    """
    Creates or reuses TaskGroups based on hierarchical path.

    Example: 'extract.transform' creates 'extract' group with 'transform' subgroup

    Args:
        group_path: Dot-separated hierarchy (e.g., "ingestion.sales")
        cache: Dictionary to store created groups

    Returns:
        TaskGroup object
    """
    if group_path in cache:
        return cache[group_path]

    parent = None
    parts = group_path.split(".")
    acc = []

    for p in parts:
        acc.append(p)
        key = ".".join(acc)
        if key not in cache:
            cache[key] = TaskGroup(group_id=p, parent_group=parent)
        parent = cache[key]

    return cache[group_path]


def _resolve_callable(path: str):
    """
    Converts string 'module.function' to actual function reference.

    Example: 'dags.etl.process_data' returns process_data function

    Args:
        path: Module path to callable (e.g., "module.submodule.function")

    Returns:
        Callable function object
    """
    mod, fn = path.rsplit(".", 1)
    return getattr(importlib.import_module(mod), fn)


# ============================================================================
# AIRFLOW MAPPINGS
# ============================================================================

# Mapping of strings to Airflow operator classes
OPERATOR_MAP = {
    "python": PythonOperator,
    "branch": BranchPythonOperator,
    "empty": EmptyOperator,
}

# Mapping of trigger rules for task execution control
TRIGGER_RULES = {
    "all_success": TriggerRule.ALL_SUCCESS,
    "all_failed": TriggerRule.ALL_FAILED,
    "all_done": TriggerRule.ALL_DONE,
    "one_success": TriggerRule.ONE_SUCCESS,
    "one_failed": TriggerRule.ONE_FAILED,
    "none_failed": TriggerRule.NONE_FAILED,
    "none_skipped": TriggerRule.NONE_SKIPPED,
    "none_failed_min_one_success": TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
}

# ============================================================================
# DAG CONFIGURATION
# ============================================================================

default_args = {
    "owner": "Analytics",
    "start_date": pendulum.datetime(2025, 1, 1, tz="UTC"),
    "execution_timeout": timedelta(minutes=4),
    "retries": 0,
}

# ============================================================================
# DYNAMIC CONFIGURATION FROM CSV
# ============================================================================

# Load configuration files
BASE_PROJECT_DIR = Path(__file__).resolve().parents[1]
CSV_DEPENDENCIES = BASE_PROJECT_DIR / "config" / "pipeline_dependencies.csv"
CSV_SOURCE_DOMAINS = BASE_PROJECT_DIR / "config" / "source_domains.csv"
CSV_TARGET_DOMAINS = BASE_PROJECT_DIR / "config" / "target_domains.csv"

df_config = pd.read_csv(CSV_DEPENDENCIES, sep=";")
df_source_domains = pd.read_csv(CSV_SOURCE_DOMAINS, sep=";")
df_target_domains = pd.read_csv(CSV_TARGET_DOMAINS, sep=";")

# Clean table names (remove whitespace)
df_config['source_table'] = df_config['source_table'].str.replace(r'\s+', '_', regex=True)
df_config['target_table'] = df_config['target_table'].str.replace(r'\s+', '_', regex=True)

# Merge with business domain mappings
df_config = df_config.merge(df_target_domains, on='target_table', how='left')
df_config = df_config.merge(df_source_domains, on='source_table', how='left', suffixes=('_target', '_source'))

# Fill missing domains with "others"
df_config['domain_target'] = df_config['domain_target'].fillna('others')
df_config['domain_source'] = df_config['domain_source'].fillna('others')

# Callbacks for result collection
success_cb = [_resolve_callable('dags.support.callbacks.collect_task_result')]
failure_cb = [_resolve_callable('dags.support.callbacks.collect_task_result')]

# Extract unique source tables
distinct_source_tables = df_config['source_table'].drop_duplicates().tolist()

# ============================================================================
# DYNAMIC TASK GENERATION
# ============================================================================

# Dictionary to store all task specifications
TASK_SCENARIO: dict[str, dict] = {}

# Main loop: create tasks for each source table
for source_table in distinct_source_tables:

    # Filter config for this specific source table
    df_filtered = df_config[df_config["source_table"] == source_table]
    target_task_groups: list[str] = []
    target_tables: list[str] = []

    # For each configuration row, create a target table task
    for _, row in df_filtered.iterrows():
        load_type = row["load_type"]

        # Map load type to source TaskGroup
        source_tg_base = 'ingestion_incremental' if load_type == 'incremental' else 'ingestion_full'

        # Map pipeline status to target TaskGroup
        target_tg_base = 'transformation' if row["pipeline_status"] == 'active' else 'transformation_dev'

        # Extract metadata from current row
        target_table = row["target_table"]
        source_table = row["source_table"]
        incremental_method = row["incremental_method"]
        domain_target = row["domain_target"]
        domain_source = row["domain_source"]

        # Group hierarchy: LOAD_TYPE.DOMAIN
        target_tg = f"{target_tg_base}.{domain_target}"

        # Create target table processing task spec (ONLY IF NOT EXISTS)
        if target_table not in TASK_SCENARIO:
            TASK_SCENARIO[target_table] = {
                "name": target_table,
                "operator": "python",
                "call": "dags.support.tasks.process_transformation",
                "group": target_tg,
                "op_kwargs": {
                    "target_table": target_table,
                },
                "trigger_rule": "all_success",
            }

        # Register target tables for later connection
        target_task_groups.append(f"{target_tg}.{target_table}")
        target_tables.append(target_table)

    # For incremental loads, create branch decision task
    if load_type == "incremental":
        callable_to_use = "dags.support.tasks.process_source_incremental"

        # Source group hierarchy: LOAD_TYPE.DOMAIN
        source_tg = f"{source_tg_base}.{domain_source}"

        # Branch task that decides which target tables to process
        TASK_SCENARIO[source_table] = {
            "name": source_table,
            "operator": "branch",
            "call": callable_to_use,
            "group": source_tg,
            "op_kwargs": {
                "source_table_method": {source_table: incremental_method},
                "target_tables": target_task_groups,
            },
            "branch_outputs": target_task_groups,
        }

# ============================================================================
# DAG DEFINITION
# ============================================================================

@dag(
    dag_id='analytics_pipeline_nrt',
    schedule_interval=NRT,
    catchup=False,
    default_args=default_args,
    max_active_runs=1,
    max_active_tasks=32,
    tags=['nrt', 'dynamic_tasks', 'analytics', TAGS[NRT]],
    render_template_as_native_obj=True,
    dagrun_timeout=timedelta(minutes=7)
)
def build_dynamic_pipeline():
    """
    Main function that builds the DAG dynamically from CSV configuration.
    Creates tasks, defines dependencies, and configures triggers.
    """

    # Local cache for TaskGroup reuse
    groups_cache: dict[str, TaskGroup] = {}

    # Dictionary to store built tasks
    built = {}

    # ========================================================================
    # TASK CONSTRUCTION
    # ========================================================================

    # Loop that converts specifications to actual Airflow tasks
    for task_id, spec in TASK_SCENARIO.items():

        # Select operator class based on specification
        op_type = spec["operator"]
        op_cls = OPERATOR_MAP.get(op_type)
        if not op_cls:
            raise ValueError(f"Unsupported operator: {op_type} (task: {task_id})")

        # Configure trigger rule (default: all_success)
        trigger_rule = TRIGGER_RULES.get(spec.get("trigger_rule", "all_success"))

        # Extract arguments from specification
        op_args = spec.get("op_args", [])
        op_kwargs = spec.get("op_kwargs", {})

        # Create/reuse TaskGroup if specified
        tg = None
        group_name = spec.get("group")
        if group_name:
            tg = _get_or_create_group(group_name, groups_cache)

        # Instantiate actual Airflow task
        built[task_id] = op_cls(
            task_id=task_id,
            python_callable=_resolve_callable(spec["call"]),
            op_args=op_args,
            op_kwargs=op_kwargs,
            trigger_rule=trigger_rule,
            task_group=tg,
        )

    # ========================================================================
    # DEPENDENCY DEFINITION
    # ========================================================================

    # Explicit connections defined in 'next' (currently unused)
    for task_id, spec in TASK_SCENARIO.items():
        for nxt in spec.get("next", []):
            built[task_id] >> built[nxt]

    # Branch task connections: connect source with outputs
    for task_id, spec in TASK_SCENARIO.items():
        if spec["operator"] == "branch":
            for out_id in spec.get("branch_outputs", []):
                # Extract task name from full path (e.g., "GROUP.SUBGROUP.task" -> "task")
                simple_task_id = out_id.split(".")[-1]
                built[task_id] >> built[simple_task_id]

    # ========================================================================
    # EXECUTION LOGGING
    # ========================================================================

    @task(retries=0, retry_delay=timedelta(minutes=1), trigger_rule=TriggerRule.ALL_DONE)
    def log_execution(**context):
        """Task that logs execution results to warehouse"""
        try:
            from pipeline_toolkit.logging import get_pipeline_logs
            return get_pipeline_logs(**context)
        except Exception as e:
            print(f"Error collecting logs: {e}")
            return {"status": "error", "details": str(e)}

    # Instantiate logging task
    log_task = log_execution()
    log_task.trigger_rule = TriggerRule.ALL_DONE

    # Connect with ALL tasks in DAG
    all_built_tasks = list(built.values())
    if all_built_tasks:
        all_built_tasks >> log_task

    # ========================================================================
    # VALIDATION TRIGGER
    # ========================================================================

    # Task that triggers validation DAG after processing
    trigger = TriggerDagRunOperator(
        task_id="trigger_data_validation",
        trigger_dag_id="data_validation_pipeline",
        wait_for_completion=False,
        trigger_rule=TriggerRule.ALL_DONE
    )

    log_task >> trigger

# Instantiate DAG
build_dynamic_pipeline()
