from typing import Dict, Optional

from lineage_tracker.context import DatabricksContextProvider
from lineage_tracker.extractor import SparkPlanExtractor
from lineage_tracker.models import LineageRecord
from lineage_tracker.parser import CatalystPlanParser
from lineage_tracker.utils import load_yaml
from lineage_tracker.writer import DeltaLineageWriter


class LineageTracker:
    def __init__(
        self,
        spark,
        lineage_table: str = "audit.etl_lineage",
        environment: str = "dev",
        dbutils=None,
        write_lineage: bool = True,
    ):
        self.spark = spark
        self.lineage_table = lineage_table
        self.environment = environment
        self.write_lineage = write_lineage
        self.extractor = SparkPlanExtractor()
        self.parser = CatalystPlanParser()
        self.context_provider = DatabricksContextProvider(dbutils=dbutils)
        self.writer = DeltaLineageWriter(spark, lineage_table)

    def _set_query_property(self, query_name: Optional[str]):
        # QueryExecutionListener can read this during Spark actions.
        # This allows listener events to be tied back to the notebook step/custom query name.
        self.spark.sparkContext.setLocalProperty("lineage.queryName", query_name)

    def _clear_query_property(self):
        self.spark.sparkContext.setLocalProperty("lineage.queryName", None)

    def sql(
        self,
        query_name: str,
        sql_text: str,
        target_table: Optional[str] = None,
        write_mode: Optional[str] = None,
        tags: Optional[Dict[str, str]] = None,
    ):
        self._set_query_property(query_name)
        df = self.spark.sql(sql_text)
        self.capture_dataframe(
            df=df,
            query_name=query_name,
            query_type="sql",
            sql_text=sql_text,
            target_table=target_table,
            write_mode=write_mode,
            tags=tags,
        )
        return df

    def materialize_with_lineage(self, df, query_name: str, action: str = "count"):
        """
        Run a Spark action with lineage.queryName set, so a registered
        QueryExecutionListener can access the active QueryExecution plan.
        """
        self._set_query_property(query_name)
        try:
            if action == "count":
                return df.count()
            if action == "collect":
                return df.collect()
            raise ValueError(f"Unsupported action: {action}")
        finally:
            self._clear_query_property()

    def capture_dataframe(
        self,
        df,
        query_name: str,
        query_type: str = "dataframe",
        sql_text: Optional[str] = None,
        target_table: Optional[str] = None,
        write_mode: Optional[str] = None,
        tags: Optional[Dict[str, str]] = None,
    ):
        plans = self.extractor.extract_from_dataframe(df)
        parsed = self.parser.parse(plans.get("analyzed_plan"))
        ctx = self.context_provider.get_context()

        record = LineageRecord(
            query_name=query_name,
            query_type=query_type,
            environment=self.environment,
            sql_text=sql_text,
            source_objects=parsed["source_objects"],
            target_object=target_table,
            columns=parsed["columns"],
            operations=parsed["operations"],
            join_conditions=parsed["join_conditions"],
            filter_conditions=parsed["filter_conditions"],
            write_mode=write_mode,
            tags=tags or {},
            notebook_path=ctx.get("notebook_path"),
            job_id=ctx.get("job_id"),
            run_id=ctx.get("run_id"),
            logical_plan=plans.get("logical_plan"),
            analyzed_plan=plans.get("analyzed_plan"),
            optimized_plan=plans.get("optimized_plan"),
            physical_plan=plans.get("physical_plan"),
        )

        if self.write_lineage:
            self.writer.write(record)

        return record

    def write_delta_table(
        self,
        df,
        target_table: str,
        mode: str = "append",
        query_name: str = "write_delta_table",
        tags: Optional[Dict[str, str]] = None,
        options: Optional[Dict[str, str]] = None,
    ):
        self.capture_dataframe(
            df=df,
            query_name=query_name,
            query_type="write_delta",
            target_table=target_table,
            write_mode=mode,
            tags=tags,
        )

        self._set_query_property(query_name)
        try:
            writer = df.write.format("delta").mode(mode)
            for key, value in (options or {}).items():
                writer = writer.option(key, value)
            writer.saveAsTable(target_table)
        finally:
            self._clear_query_property()

    def run_queries_from_yaml(self, yaml_path: str):
        config = load_yaml(yaml_path)
        results = {}

        for query in config.get("queries", []):
            if not query.get("enabled", True):
                continue

            query_type = query.get("type", "sql").lower()
            if query_type != "sql":
                raise ValueError(f"Unsupported query type: {query_type}")

            name = query["name"]
            sql_text = query["sql"]
            target_table = query.get("target_table")
            write_mode = query.get("write_mode", "append")
            tags = query.get("tags", {})

            df = self.sql(
                query_name=name,
                sql_text=sql_text,
                target_table=target_table,
                write_mode=write_mode,
                tags=tags,
            )

            if target_table:
                self.write_delta_table(
                    df=df,
                    target_table=target_table,
                    mode=write_mode,
                    query_name=f"write_{name}",
                    tags=tags,
                )

            results[name] = df

        return results
