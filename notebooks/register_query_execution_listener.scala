// Databricks notebook source
// MAGIC %md
// MAGIC # Register Spark SQL QueryExecutionListener
// MAGIC
// MAGIC Use this when you want the listener itself to access Catalyst query plans while a notebook query runs.
// MAGIC This is a **JVM/Scala listener**, because Python listeners do not reliably expose Spark SQL `QueryExecution` internals.

// COMMAND ----------

import org.apache.spark.sql.execution.QueryExecution
import org.apache.spark.sql.util.QueryExecutionListener
import scala.collection.mutable.ArrayBuffer

// COMMAND ----------

case class ListenerLineageEvent(
  event_time: String,
  function_name: String,
  duration_ms: Double,
  query_name: String,
  notebook_path: String,
  analyzed_plan: String,
  optimized_plan: String,
  physical_plan: String
)

// COMMAND ----------

object NotebookLineageBuffer {
  val events = ArrayBuffer[ListenerLineageEvent]()
}

// COMMAND ----------

val lineageListener = new QueryExecutionListener {

  override def onSuccess(functionName: String, qe: QueryExecution, durationNs: Long): Unit = {
    try {
      val props = qe.sparkSession.sparkContext.getLocalProperties

      val queryName = Option(props.getProperty("lineage.queryName")).getOrElse(functionName)
      val notebookPath = try {
        dbutils.notebook.getContext.notebookPath.getOrElse("")
      } catch {
        case _: Throwable => ""
      }

      val event = ListenerLineageEvent(
        event_time = java.time.Instant.now().toString,
        function_name = functionName,
        duration_ms = durationNs.toDouble / 1000000.0,
        query_name = queryName,
        notebook_path = notebookPath,
        analyzed_plan = qe.analyzed.treeString,
        optimized_plan = qe.optimizedPlan.treeString,
        physical_plan = qe.executedPlan.treeString
      )

      NotebookLineageBuffer.events.synchronized {
        NotebookLineageBuffer.events += event
      }
    } catch {
      case e: Throwable => println(s"Lineage listener failed: ${e.getMessage}")
    }
  }

  override def onFailure(functionName: String, qe: QueryExecution, exception: Exception): Unit = {
    println(s"Spark SQL query failed in $functionName: ${exception.getMessage}")
    try {
      println(qe.analyzed.treeString)
    } catch {
      case _: Throwable =>
    }
  }
}

spark.listenerManager.register(lineageListener)

// COMMAND ----------

// MAGIC %md
// MAGIC ## Smoke test
// MAGIC The listener should capture this query plan after the action runs.

// COMMAND ----------

spark.sparkContext.setLocalProperty("lineage.queryName", "listener_smoke_test")
spark.sql("SELECT 1 AS id, 'ok' AS status").count()
spark.sparkContext.setLocalProperty("lineage.queryName", null)

// COMMAND ----------

NotebookLineageBuffer.events.toSeq.toDF().display()
