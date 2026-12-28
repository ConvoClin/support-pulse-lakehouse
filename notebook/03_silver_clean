from pyspark.sql import functions as F
from pyspark.sql.window import Window

bronze_df = spark.table("workspace.support_pulse.bronze_tickets")

staged = (
    bronze_df
    .withColumn("event_ts", F.expr("try_cast(updated_at AS TIMESTAMP)"))
    .withColumn("body_clean", F.trim(F.col("body")))
    .withColumn(
        "is_valid",
        F.col("ticket_id").isNotNull() & (F.col("body_clean") != "") & F.col("event_ts").isNotNull(),
    )
)

# Quarantine invalid rows with a reason
quarantine_df = (
    staged.filter(~F.col("is_valid"))
    .withColumn(
        "quarantine_reason",
        F.when(F.col("ticket_id").isNull(), "missing_ticket_id")
         .when(F.col("body_clean") == "", "empty_body")
         .otherwise("invalid_timestamp"),
    )
    .select("ticket_id", "channel", "priority", "updated_at", "body", "quarantine_reason", "_source_file", "_ingested_at")
)
quarantine_df.write.mode("overwrite").format("delta").saveAsTable("workspace.support_pulse.silver_quarantine")

# Deduplicate valid rows
win = Window.partitionBy("ticket_id").orderBy(F.col("event_ts").desc(), F.col("_ingested_at").desc())
silver_df = (
    staged.filter(F.col("is_valid"))
    .withColumn("rn", F.row_number().over(win))
    .filter(F.col("rn") == 1)
    .withColumn(
        "body_redacted",
        F.regexp_replace(
            F.regexp_replace(F.col("body_clean"), r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}", "[REDACTED_EMAIL]"),
            r"\b\d{3}[-.]?\d{3}[-.]?\d{4}\b",
            "[REDACTED_PHONE]",
        ),
    )
    .select("ticket_id", "channel", "priority", "event_ts", "body_redacted", "_source_file")
)
silver_df.write.mode("overwrite").format("delta").saveAsTable("workspace.support_pulse.silver_tickets")
