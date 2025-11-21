# Dynamic ELT Pipelines with Apache Airflow

> Production-ready data pipeline architecture with automatic DAG generation

## 📌 Overview

This project demonstrates an **enterprise-grade ELT architecture** using Apache Airflow, where DAGs are generated automatically from configuration files rather than being manually coded.

**Key Achievement**: Instead of maintaining hundreds of duplicate DAG files, a single generator creates all necessary pipelines from CSV configs.

## 🏗️ Architecture

```
PostgreSQL (Source) → S3 (Staging) → PostgreSQL (Warehouse)
```

**Pipeline Types**:
1. **Full Load Manual** - On-demand complete table refresh
2. **Full Load Auto** - Scheduled daily complete refresh (1 AM)
3. **Incremental NRT** - Near real-time delta loads (every 5 min)
4. **Analytics Pipeline** - Dynamic transformation orchestration

## 🛠️ Technical Stack

- Apache Airflow 2.x (TaskFlow API)
- PostgreSQL (source & warehouse)
- AWS S3 (staging layer)
- Python 3.x (pandas, boto3)
- CSV-driven configuration

## 📁 Project Structure

```
airflow-elt-portfolio/
├── dags/
│   ├── full_load_manual/
│   │   └── generate_dags_full_manual.py      # Dynamic DAG generator
│   ├── full_load_auto/
│   │   └── generate_dags_full_auto.py         # Scheduled DAG generator
│   ├── incremental_nrt/
│   │   └── generate_dags_incremental_nrt.py   # NRT DAG generator
│   └── analytics_pipeline_nrt.py              # CSV-driven transformation pipeline
│
├── pipeline_toolkit/
│   ├── extraction.py           # EL functions (extract, load, incremental)
│   ├── transformation.py       # Transform functions & sensors
│   └── schema_manager.py       # Schema management from CSV
│
└── config/
    ├── tables.py               # Table lists by load type
    ├── schedules.py            # Centralized schedule definitions
    ├── schema.csv              # DDL, SELECT, and column order specs
    └── incremental.csv         # Partition configs for incremental loads
```

## 🌟 Key Features

### 1. Dynamic DAG Generation

**Problem**: Creating 100+ DAGs manually = massive code duplication.

**Solution**: One generator + config list = all DAGs automatically.

```python
# Instead of 100 files with duplicate code...
for table in TABLES_FULL_MANUAL:
    globals()[f"dag_{table}"] = create_dag(table)

# ✅ Generates 100 DAGs from 1 function
```

### 2. CSV-Driven Schema Management

All table metadata in one place:

```csv
table_name;create;select;order
orders;order_id BIGINT;order_id;order_id
orders;customer_id INT;customer_id;customer_id
```

**Benefits**:
- Single source of truth
- Easy version control
- Automated SQL generation
- Guaranteed column order for COPY

### 3. Optimized Chunked Extraction

```python
# Calculates optimal chunk size based on columns
chunk_size = calc_chunk_size(table)

# Streams data without loading all into memory
while rows := cursor.fetchmany(chunk_size):
    csv_writer.writerows(rows)
```

**Features**:
- Memory-efficient streaming
- GZIP compression (level 4)
- S3 multipart upload
- Detailed performance logging

### 4. Incremental Window-Based Loading

```python
# Extract only last N days
window_start = today - timedelta(days=60)
SELECT * FROM table WHERE date_column >= '{window_start}'

# Atomic replace
BEGIN;
DELETE FROM warehouse WHERE date >= '{window_start}';
COPY FROM s3://...;
COMMIT;
```

### 5. Dynamic Transformation Pipeline

Built from CSV configuration with:
- TaskGroups for organization
- Branch operators for conditional logic
- External task sensors for dependencies
- Automatic logging and validation

## 🚀 How It Works

### Full Load Pipeline

```python
@dag(schedule_interval=MANUAL)
def pipeline():
    @task()
    def drop():
        return drop_table(table_destination)

    @task()
    def create():
        return create_table_if_not_exists(table, table_destination)

    @task()
    def extract():
        return extract_upload_full(table, S3_BUCKET, s3_key)

    @task()
    def copy():
        return copy_from_s3(table_destination, S3_BUCKET, s3_key, IAM_ROLE, columns)

    drop() >> create() >> extract() >> copy()
```

**Flow**: Drop → Create → Extract (source → S3) → COPY (S3 → warehouse)

### Incremental NRT Pipeline

```python
@dag(schedule_interval="*/5 7-18 * * 1-6")  # Every 5 min
def pipeline():
    window = calc_window()                    # Last 60 days
    payload = extract(window)                 # Incremental extract
    delete_copy(payload)                      # Atomic DELETE+COPY
```

**Flow**: Calculate Window → Extract Delta → Atomic Replace

## 💡 Design Patterns Applied

### Configuration-Driven Architecture
- CSV configs for tables, schemas, schedules
- Zero code changes for new tables
- Easy to audit and version

### Factory Pattern
- `create_dag()` generates DAG objects
- Registered via `globals()` for Airflow discovery

### Streaming ETL
- Chunked processing (not batch)
- Incremental compression and upload
- Memory efficient for large datasets

### Atomic Transactions
- BEGIN/COMMIT for incremental loads
- Safety checks (minimum file size)
- Rollback on failure

## 📊 Technical Highlights

**Extraction**:
- Dynamic chunk sizing (10M / columns)
- GZIP compression with optimized level
- S3 multipart transfer configuration
- Detailed telemetry per chunk

**Loading**:
- PostgreSQL COPY command
- IAM role-based authentication
- Column order from CSV config
- Error handling (MAXERROR, ACCEPTINVCHARS)

**Transformation**:
- TaskGroup hierarchy from CSV
- Dynamic callable resolution
- Branch operators for conditional logic
- External task sensors for dependencies

## 🔧 Configuration Examples

**schedules.py**:
```python
DAILY = "0 1 * * 1-5"           # 1 AM weekdays
NRT = "*/5 7-18 * * 1-6"        # Every 5 min
MANUAL = None                    # On-demand
```

**tables.py**:
```python
TABLES_FULL_MANUAL = ('orders', 'products', ...)
TABLES_INCREMENTAL_NRT = ('orders', 'inventory_movements', ...)
```

**incremental.csv**:
```csv
table_name,partition_column,window_days,nrt_window_days
orders,order_date,120,60
```

## 🎯 Real-World Application

This architecture was designed to handle:
- Multiple table ingestion strategies (full, incremental, NRT)
- Hundreds of tables with minimal code duplication
- High-frequency updates (5-minute refresh cycles)
- Large datasets with memory-efficient processing
- Complex transformation dependencies

## 📝 Key Takeaways

✅ **Dynamic Generation** - 1 generator creates N DAGs automatically
✅ **CSV Configuration** - Schema and metadata centralized
✅ **Streaming ETL** - Memory-efficient chunked processing
✅ **Incremental Patterns** - Window-based delta loads
✅ **TaskFlow API** - Modern Airflow with @dag/@task decorators
✅ **Modular Code** - Reusable functions in separate modules
✅ **Production Ready** - Logging, error handling, atomic transactions

---

**About**: This is an anonymized demonstration of a production data engineering system, showcasing advanced Airflow patterns and scalable ELT architecture.
