import os
import re
import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

EMAIL_RE = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")
PHONE_RE = re.compile(r"\b\d{3}[-.]?\d{3}[-.]?\d{4}\b")

CATALOG = os.getenv("SUPPORT_PULSE_CATALOG", "workspace")
SCHEMA = os.getenv("SUPPORT_PULSE_SCHEMA", "support_pulse")

BRONZE_TBL = f"{CATALOG}.{SCHEMA}.bronze_tickets"
QUARANTINE_TBL = f"{CATALOG}.{SCHEMA}.silver_quarantine"
SILVER_TBL = f"{CATALOG}.{SCHEMA}.silver_tickets"
GOLD_TBL = f"{CATALOG}.{SCHEMA}.gold_ticket_ai"


@pytest.fixture(scope="session")
def spark() -> SparkSession:
    session = SparkSession.getActiveSession()
    if session is None:
        session = (
            SparkSession.builder.appName("SupportPulseDQTests")
            .enableHiveSupport()
            .getOrCreate()
        )
    return session


def _count(spark: SparkSession, table: str) -> int:
    assert spark.catalog.tableExists(table), f"Missing table: {table}"
    return spark.table(table).count()


def test_row_counts_and_conservation(spark: SparkSession):
    bronze_cnt = _count(spark, BRONZE_TBL)
    quarantine_cnt = _count(spark, QUARANTINE_TBL)
    silver_cnt = _count(spark, SILVER_TBL)
    gold_cnt = _count(spark, GOLD_TBL)

    assert bronze_cnt > 0, "bronze_tickets must not be empty"
    assert quarantine_cnt > 0, "silver_quarantine should capture seeded malformed rows"
    assert silver_cnt > 0, "silver_tickets must not be empty"
    assert gold_cnt == silver_cnt, (
        f"Gold/Silver row mismatch: gold={gold_cnt}, silver={silver_cnt}"
    )

    # Deduplicated valid rows + quarantined invalid rows cannot exceed Bronze
    assert silver_cnt + quarantine_cnt <= bronze_cnt, (
        f"Conservation violated: silver({silver_cnt}) + quarantine({quarantine_cnt}) > bronze({bronze_cnt})"
    )


def test_silver_uniqueness_and_quarantine_reasons(spark: SparkSession):
    silver_df = spark.table(SILVER_TBL)
    total = silver_df.count()
    distinct_ids = silver_df.select("ticket_id").distinct().count()
    assert total == distinct_ids, f"Duplicate ticket_ids in Silver: {total} vs {distinct_ids}"

    null_or_blank = silver_df.filter(
        F.col("ticket_id").isNull()
        | F.col("body_redacted").isNull()
        | (F.trim(F.col("body_redacted")) == "")
        | F.col("event_ts").isNull()
    ).count()
    assert null_or_blank == 0, f"Found {null_or_blank} invalid rows in silver_tickets"

    bad_reasons = (
        spark.table(QUARANTINE_TBL)
        .filter(
            ~F.col("quarantine_reason").isin(
                ["missing_ticket_id", "empty_body", "invalid_timestamp"]
            )
        )
        .count()
    )
    assert bad_reasons == 0, f"Unexpected quarantine_reason values: {bad_reasons}"


@pytest.mark.parametrize(
    "table_name,column_name",
    [
        (SILVER_TBL, "body_redacted"),
        (GOLD_TBL, "body_redacted"),
        (GOLD_TBL, "draft_reply"),
    ],
)
def test_no_raw_email_or_phone_pii(spark: SparkSession, table_name: str, column_name: str):
    df = spark.table(table_name)
    assert column_name in df.columns, f"{column_name} missing from {table_name}"

    rows = (
        df.select("ticket_id", column_name)
        .where(F.col(column_name).isNotNull())
        .collect()
    )

    leaks = []
    for row in rows:
        text = row[column_name]
        if EMAIL_RE.search(text) or PHONE_RE.search(text):
            leaks.append(row["ticket_id"])

    assert not leaks, f"PII leak in {table_name}.{column_name} for tickets: {leaks[:10]}"


def test_gold_replies_non_empty_and_cited(spark: SparkSession):
    gold_df = spark.table(GOLD_TBL)
    rows = gold_df.select("ticket_id", "draft_reply").collect()
    assert len(rows) > 0, "gold_ticket_ai has no rows"

    empty_replies = [r["ticket_id"] for r in rows if not r["draft_reply"] or not r["draft_reply"].strip()]
    assert not empty_replies, f"Empty draft_reply for tickets: {empty_replies[:10]}"

    uncited = [r["ticket_id"] for r in rows if r["ticket_id"] not in r["draft_reply"]]
    citation_rate = (len(rows) - len(uncited)) / len(rows)
    assert citation_rate >= 0.90, (
        f"Citation rate {citation_rate:.1%} below 90%; uncited={uncited[:10]}"
    )
