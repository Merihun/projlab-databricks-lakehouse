"""Yesterday's version of the customer merge. Step "Fix the duplicate-producing MERGE": after it ran on the
day-17 batch, silver had duplicate customer_ids. Do not fix this file; write debug/merge_v1.py."""

from pyspark.sql import functions as F


def merge_customers(spark, batch, target: str = "fernhill.silver.customers") -> None:
    email = F.lower(F.trim(F.col("email")))
    updates = batch.select(
        "customer_id",
        email.alias("email"),
        F.coalesce(email.rlike(r"^[^@\s]+@[^@\s]+\.[A-Za-z]{2,}$"), F.lit(False)).alias("is_valid_email"),
        F.initcap(F.trim("first_name")).alias("first_name"),
        F.initcap(F.trim("last_name")).alias("last_name"),
        F.upper("country_code").alias("country_code"),
        "loyalty_tier",
        (F.col("op") == "D").alias("is_deleted"),
        "event_ts",
        "lsn",
    )
    updates.createOrReplaceTempView("customer_updates_v0")
    spark.sql(f"""
        MERGE INTO {target} t
        USING customer_updates_v0 s
        ON t.customer_id = s.customer_id
        WHEN MATCHED AND s.event_ts > t.event_ts THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)
