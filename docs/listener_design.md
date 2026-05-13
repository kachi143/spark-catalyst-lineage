# Query Plan Access from Listener

Use `org.apache.spark.sql.util.QueryExecutionListener`, not a generic `SparkListener`, when the listener must access Catalyst query plans.

`QueryExecutionListener.onSuccess(functionName, qe, durationNs)` receives a `QueryExecution` object. From that object the listener can access:

```scala
qe.logical
qe.analyzed
qe.optimizedPlan
qe.executedPlan
```

For Databricks notebooks, this fires when a Spark SQL/DataFrame action executes, for example:

```python
df.count()
df.write.saveAsTable("target")
spark.sql("INSERT INTO target SELECT ...")
```

## Important limitation

A plain `SparkListener` sees jobs, stages, tasks, and SQL execution IDs, but it does not directly expose the full Catalyst `QueryExecution` object. For query plan lineage, use `QueryExecutionListener`.

## How to identify notebook query names

Before running the action from Python, set a local property:

```python
spark.sparkContext.setLocalProperty("lineage.queryName", "customer_account_join")
df.write.format("delta").mode("overwrite").saveAsTable("silver.customer_account")
spark.sparkContext.setLocalProperty("lineage.queryName", None)
```

The Scala listener can read this property:

```scala
qe.sparkSession.sparkContext.getLocalProperties.getProperty("lineage.queryName")
```

## Do not write Delta directly inside the listener unless guarded

Writing to Delta from inside `onSuccess` can trigger another Spark query, which can recursively trigger the listener again. Safer options:

1. Store events in an in-memory buffer and flush from notebook code.
2. Write to an external log sink.
3. Add a recursion guard local property before writing audit rows.

The sample notebook stores events in `NotebookLineageBuffer` and displays them for validation.
