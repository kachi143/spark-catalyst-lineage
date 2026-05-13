class DeltaLineageWriter:
    def __init__(self, spark, lineage_table: str):
        self.spark = spark
        self.lineage_table = lineage_table

    def write(self, record):
        data = [record.as_dict()]
        df = self.spark.createDataFrame(data)
        df.write.format("delta").mode("append").saveAsTable(self.lineage_table)
