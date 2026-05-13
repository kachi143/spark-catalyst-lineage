from lineage_tracker.tracker import LineageTracker


def run(spark):
    tracker = LineageTracker(
        spark=spark,
        lineage_table="audit.etl_lineage",
        environment="dev",
        write_lineage=True,
    )

    df = tracker.sql(
        query_name="customer_account_join",
        sql_text="""
        SELECT c.customer_id,
               c.customer_name,
               a.account_id
        FROM bronze.customer_raw c
        JOIN bronze.account_raw a
          ON c.customer_id = a.customer_id
        WHERE c.active_flag = 'Y'
        """,
        tags={"domain": "customer", "layer": "silver"},
    )

    tracker.write_delta_table(
        df=df,
        target_table="silver.customer_account",
        mode="overwrite",
        query_name="write_customer_account",
        tags={"pipeline": "customer_etl"},
    )
