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
