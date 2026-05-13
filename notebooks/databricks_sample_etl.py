# Databricks notebook source
# MAGIC %md
# MAGIC # Spark Catalyst Lineage Tracker - Sample ETL

# COMMAND ----------

# Run this if package files are stored in Workspace/Repos.
# from lineage_tracker.tracker import LineageTracker

# COMMAND ----------

from lineage_tracker.tracker import LineageTracker

tracker = LineageTracker(
    spark=spark,
    lineage_table="audit.etl_lineage",
    environment="dev",
    dbutils=dbutils,
    write_lineage=True,
)

# COMMAND ----------

sql_text = """
SELECT c.customer_id,
       c.customer_name,
       a.account_id,
       a.account_status
FROM bronze.customer_raw c
JOIN bronze.account_raw a
  ON c.customer_id = a.customer_id
WHERE c.active_flag = 'Y'
"""

df = tracker.sql(
    query_name="customer_account_join",
    sql_text=sql_text,
    tags={"domain": "customer", "layer": "silver", "notebook_step": "join_customer_account"},
)

# COMMAND ----------

tracker.write_delta_table(
    df=df,
    target_table="silver.customer_account",
    mode="overwrite",
    query_name="write_customer_account",
    tags={"domain": "customer", "pipeline": "customer_etl"},
)

# COMMAND ----------

# Run user-defined custom queries from YAML.
# Change path based on your Databricks Repo location.
# tracker.run_queries_from_yaml("/Workspace/Repos/<user>/<repo>/examples/custom_queries.yml")
