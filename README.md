# Spark Catalyst Lineage Tracker for Databricks

A GitHub-ready PySpark/Databricks project to capture ETL lineage from running notebooks using Spark Catalyst query plans, custom query registration, Delta audit tables, and configurable metadata capture.

## What this project captures

- Source tables and views from Spark Catalyst analyzed plans
- Columns used in projections, filters, joins, aggregations, and windows
- Transformation operations such as `Project`, `Filter`, `Join`, `Aggregate`, `Window`, `Union`, `Sort`, and `Generate`
- SQL text for user-defined/custom queries
- Target table from explicit write wrappers
- Notebook path, job/run metadata, timestamp, environment, and optional tags
- Raw logical/analyzed/optimized/physical plans for debugging

## What this project does not magically capture

Catalyst is powerful, but it is not a complete business lineage engine by itself. You still need explicit wrappers for reliable target capture, business rule names, dynamic SQL labels, external APIs, `dbutils.fs` movements, Python-only transformations, and UDF internals.

For production lineage, combine this project with Unity Catalog lineage, Delta table history, workflow/job metadata, and custom ETL wrappers.

---

## Repository Structure

```text
spark-catalyst-lineage/
├── lineage_tracker/
│   ├── __init__.py
│   ├── config.py
│   ├── context.py
│   ├── extractor.py
│   ├── parser.py
│   ├── models.py
│   ├── writer.py
│   ├── tracker.py
│   └── utils.py
├── notebooks/
│   └── databricks_sample_etl.py
├── examples/
│   ├── custom_queries.yml
│   └── sample_usage.py
├── config/
│   └── lineage_config.yml
├── tests/
│   └── test_parser.py
├── scripts/
│   └── create_lineage_table.sql
├── requirements.txt
└── README.md
```

---

## Quick Start on Databricks

### 1. Create the lineage audit table

Run:

```sql
CREATE DATABASE IF NOT EXISTS audit;

CREATE TABLE IF NOT EXISTS audit.etl_lineage (
    lineage_id STRING,
    event_timestamp TIMESTAMP,
    environment STRING,
    notebook_path STRING,
    job_id STRING,
    run_id STRING,
    query_name STRING,
    query_type STRING,
    sql_text STRING,
    source_objects ARRAY<STRING>,
    target_object STRING,
    columns ARRAY<STRING>,
    operations ARRAY<STRING>,
    join_conditions ARRAY<STRING>,
    filter_conditions ARRAY<STRING>,
    write_mode STRING,
    tags MAP<STRING, STRING>,
    logical_plan STRING,
    analyzed_plan STRING,
    optimized_plan STRING,
    physical_plan STRING
)
USING DELTA;
```

### 2. Import the package in a Databricks notebook

```python
from lineage_tracker.tracker import LineageTracker

tracker = LineageTracker(
    spark=spark,
    lineage_table="audit.etl_lineage",
    environment="dev"
)
```

### 3. Run custom SQL with lineage capture

```python
sql_text = """
SELECT c.customer_id,
       c.customer_name,
       a.account_id
FROM bronze.customer_raw c
JOIN bronze.account_raw a
  ON c.customer_id = a.customer_id
WHERE c.active_flag = 'Y'
"""

df = tracker.sql(
    query_name="customer_account_join",
    sql_text=sql_text,
    tags={"domain": "customer", "layer": "silver"}
)
```

### 4. Write with lineage capture

```python
tracker.write_delta_table(
    df=df,
    target_table="silver.customer_account",
    mode="overwrite",
    query_name="write_customer_account",
    tags={"pipeline": "customer_etl"}
)
```

---

## Adding Custom Queries

Users can add SQL queries in `examples/custom_queries.yml`:

```yaml
queries:
  - name: customer_account_join
    type: sql
    enabled: true
    target_table: silver.customer_account
    write_mode: overwrite
    tags:
      domain: customer
      layer: silver
    sql: |
      SELECT c.customer_id,
             c.customer_name,
             a.account_id
      FROM bronze.customer_raw c
      JOIN bronze.account_raw a
        ON c.customer_id = a.customer_id
      WHERE c.active_flag = 'Y'

  - name: active_accounts
    type: sql
    enabled: true
    target_table: silver.active_accounts
    write_mode: append
    tags:
      domain: account
      layer: silver
    sql: |
      SELECT account_id,
             customer_id,
             account_status
      FROM bronze.account_raw
      WHERE account_status = 'ACTIVE'
```

Then run:

```python
tracker.run_queries_from_yaml("/Workspace/Repos/your-repo/examples/custom_queries.yml")
```

For local testing outside Databricks, use a normal file path.

---

## Dynamic Features

This project supports:

- Multiple queries from YAML
- Optional auto-write to Delta target tables
- User tags per query
- Environment values such as dev/test/prod
- Notebook/job/run metadata capture when running on Databricks
- Raw Catalyst plan storage
- Parser extension for custom rules
- Safe fallback if Databricks context is unavailable

---

## Example Lineage Output

```json
{
  "query_name": "customer_account_join",
  "source_objects": ["bronze.customer_raw", "bronze.account_raw"],
  "target_object": "silver.customer_account",
  "columns": ["customer_id", "customer_name", "account_id", "active_flag"],
  "operations": ["Project", "Filter", "Join", "Relation"],
  "write_mode": "overwrite",
  "tags": {
    "domain": "customer",
    "layer": "silver"
  }
}
```

---

## Recommended Production Enhancements

For a real enterprise implementation, add:

- Unity Catalog table lineage integration
- Delta `DESCRIBE HISTORY` enrichment
- Workflow task/run metadata
- Error lineage for failed jobs
- Column-level lineage parser improvements
- UDF registry and manual transformation labels
- Dashboard over `audit.etl_lineage`
- Data quality rule results per ETL step

---

## Install Locally

```bash
pip install -r requirements.txt
pytest tests/
```

---

## Run Tests

```bash
pytest -q
```

## Listener-based query plan access in Databricks notebooks

For listener-based capture, use the Scala notebook:

```text
notebooks/register_query_execution_listener.scala
```

This registers a Spark SQL `QueryExecutionListener`. That listener receives the actual Spark `QueryExecution` object during notebook query execution and can access:

```scala
qe.analyzed.treeString
qe.optimizedPlan.treeString
qe.executedPlan.treeString
```

Do **not** use a generic `SparkListener` for Catalyst lineage. A generic Spark listener sees jobs/stages/tasks, but it does not directly receive the Catalyst query plan.

Recommended usage from Python notebooks:

```python
tracker = LineageTracker(spark, lineage_table="audit.etl_lineage", dbutils=dbutils)

df = tracker.sql(
    query_name="customer_account_join",
    sql_text="""
    SELECT c.customer_id, a.account_id
    FROM bronze.customer_raw c
    JOIN bronze.account_raw a
      ON c.customer_id = a.customer_id
    """
)

tracker.write_delta_table(
    df=df,
    target_table="silver.customer_account",
    mode="overwrite",
    query_name="write_customer_account"
)
```

`write_delta_table()` sets this Spark local property before the write action:

```python
spark.sparkContext.setLocalProperty("lineage.queryName", query_name)
```

The Scala listener can read that property and associate the Catalyst query plan with the notebook step/custom query name.

Validation step after registering the listener:

```scala
spark.sparkContext.setLocalProperty("lineage.queryName", "listener_smoke_test")
spark.sql("SELECT 1 AS id").count()
spark.sparkContext.setLocalProperty("lineage.queryName", null)

NotebookLineageBuffer.events.toSeq.toDF().display()
```

If the buffer shows rows with `analyzed_plan`, `optimized_plan`, and `physical_plan`, the listener has access to the query plan.
