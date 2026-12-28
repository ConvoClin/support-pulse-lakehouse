from pyspark.sql import functions as F

VOLUME_PATH = "/Volumes/workspace/support_pulse/raw_tickets/*.jsonl"

bronze_df = (
    spark.read.text(VOLUME_PATH)
    .withColumn("parsed", F.from_json("value", "ticket_id STRING, channel STRING, priority STRING, updated_at STRING, body STRING"))
    .select(
        F.col("parsed.ticket_id").alias("ticket_id"),
        F.col("parsed.channel").alias("channel"),
        F.col("parsed.priority").alias("priority"),
        F.col("parsed.updated_at").alias("updated_at"),
        F.col("parsed.body").alias("body"),
        F.col("value").alias("raw_payload"),
        F.col("_metadata.file_path").alias("_source_file"),
        F.current_timestamp().alias("_ingested_at"),
    )
)

bronze_df.write.mode("overwrite").format("delta").saveAsTable("workspace.support_pulse.bronze_tickets")
