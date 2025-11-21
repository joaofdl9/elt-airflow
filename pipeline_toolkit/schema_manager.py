"""
Schema management utilities for dynamic DAG generation.

Reads table schemas, column orders, and partition configs from CSV files.
"""

import pandas as pd
import os


def get_create_sql(table_name):
    """
    Generates CREATE TABLE SQL from schema CSV.

    Args:
        table_name: Table name to lookup

    Returns:
        CREATE TABLE IF NOT EXISTS SQL statement
    """
    current_dir = os.path.dirname(os.path.dirname(__file__))
    filename = os.path.join(current_dir, 'config', 'schema.csv')

    df = pd.read_csv(filename, sep=';', encoding='utf-8')
    df.columns = df.columns.str.strip()

    cols = df[df['table_name'] == table_name]['create'].tolist()

    columns_joined = ',\n    '.join(cols)
    sql = f"CREATE TABLE IF NOT EXISTS {{table_destino}} (\n    {columns_joined}\n);"

    print(f"CREATE SQL GENERATED: {sql}")

    return sql


def get_select_sql(table_name):
    """
    Generates SELECT SQL from schema CSV.

    Args:
        table_name: Table name to lookup

    Returns:
        SELECT statement with all columns
    """
    current_dir = os.path.dirname(os.path.dirname(__file__))
    filename = os.path.join(current_dir, 'config', 'schema.csv')

    df = pd.read_csv(filename, sep=';', encoding='utf-8')
    df.columns = df.columns.str.strip()

    cols = df[df['table_name'] == table_name]['select'].tolist()

    sql = f"SELECT {', '.join(cols)} FROM {table_name}"
    print(f"SQL GENERATED: {sql}")

    return sql


def get_redshift_column_order(table_name):
    """
    Gets column order for COPY command from schema CSV.

    Args:
        table_name: Table name to lookup

    Returns:
        Comma-separated column names
    """
    current_dir = os.path.dirname(os.path.dirname(__file__))
    filename = os.path.join(current_dir, 'config', 'schema.csv')

    df = pd.read_csv(filename, sep=';', encoding='utf-8')
    cols = df[df['table_name'] == table_name]['order'].tolist()

    order = ','.join(cols)
    print(f"COLUMN ORDER: {order}")

    return order


def load_sql(filename: str) -> str:
    """
    Loads SQL file from scripts/sql/ directory.

    Args:
        filename: SQL file name (with or without .sql extension)

    Returns:
        SQL file contents as string
    """
    if not filename.endswith('.sql'):
        filename = f"{filename}.sql"

    current_dir = os.path.dirname(os.path.dirname(__file__))
    sql_path = os.path.join(current_dir, 'sql', filename)

    if not os.path.exists(sql_path):
        raise FileNotFoundError(f"File not found: {sql_path}")

    with open(sql_path, "r", encoding="utf-8") as f:
        sql = f.read()
        print(f"\n{'='*80}")
        print(f"SQL LOADED: {filename}")
        print(f"{'='*80}")
        print(sql)
        print(f"{'='*80}\n")
        return sql


def calc_chunk_size(table_name):
    """
    Calculates optimal chunk size based on number of columns.

    More columns = smaller chunks (to avoid memory issues).

    Args:
        table_name: Table name

    Returns:
        Chunk size (integer)
    """
    current_dir = os.path.dirname(os.path.dirname(__file__))
    filename = os.path.join(current_dir, 'config', 'schema.csv')

    df = pd.read_csv(filename, sep=';', encoding='utf-8')
    df.columns = df.columns.str.strip()

    # Count columns for this table
    num_columns = len(df[df['table_name'] == table_name])

    # Calculate chunk size (more columns = smaller chunks)
    chunk = min(10_000_000 // num_columns, 1_000_000)
    chunk_final = max(chunk, 50_000)

    print(f"[CHUNK SIZE] Table: {table_name} | Columns: {num_columns} | Chunk: {chunk_final:,}")

    return chunk_final


def get_partition_info(table_name):
    """
    Returns partition configuration for incremental loads.

    Args:
        table_name: Table name

    Returns:
        Dict with partition_column, window_days, nrt_window_days
    """
    current_dir = os.path.dirname(os.path.dirname(__file__))
    filename = os.path.join(current_dir, 'config', 'incremental.csv')

    df = pd.read_csv(filename, sep=',', encoding='utf-8')
    df.columns = df.columns.str.strip()

    row = df[df['table_name'] == table_name]

    if row.empty:
        raise ValueError(f"Table {table_name} not configured for incremental load")

    return {
        'partition_column': row['partition_column'].values[0],
        'window_days': int(row['window_days'].values[0]),
        'nrt_window_days': int(row['nrt_window_days'].values[0])
    }
