import time
from datetime import datetime, timezone
from uuid import uuid4

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from banking_etl.config import CONFIG

RUN_SCHEMA = StructType([
    StructField("run_id", StringType(), nullable=False),
    StructField("batch_id", StringType(), nullable=True),
    StructField("layer", StringType(), nullable=False),
    StructField("table_name", StringType(), nullable=False),
    StructField("status", StringType(), nullable=False),
    StructField("rows_read", LongType(), nullable=True),
    StructField("rows_written", LongType(), nullable=True),
    StructField("rows_quarantined", LongType(), nullable=True),
    StructField("duration_sec", DoubleType(), nullable=False),
    StructField("freshness_max_ts", TimestampType(), nullable=True),
    StructField("error_message", StringType(), nullable=True),
    StructField("recorded_at", TimestampType(), nullable=False),
])


def generate_run_id() -> str:
    return f"run_{datetime.now(timezone.utc).strftime('%Y%m%d_%H%M%S')}_{uuid4().hex[:6]}"


def get_max_timestamp(spark: SparkSession, table_fqn: str, ts_col: str):
    if ts_col not in spark.read.table(table_fqn).columns:
        return None
    row = spark.read.table(table_fqn).select(F.max(F.col(ts_col)).alias("max_ts")).first()
    return row["max_ts"] if row else None


def log_step_run(
    spark: SparkSession,
    run_id: str,
    layer: str,
    table_name: str,
    status: str,
    start_time: float,
    batch_id: str | None = None,
    rows_read: int | None = None,
    rows_written: int | None = None,
    rows_quarantined: int | None = None,
    freshness_max_ts=None,
    error_message: str | None = None,
) -> str:
    obs_table = CONFIG.full_table_name(CONFIG.observability_table)
    duration_sec = round(time.perf_counter() - start_time, 2)

    record = [(
        run_id,
        batch_id,
        layer,
        table_name,
        status,
        rows_read,
        rows_written,
        rows_quarantined,
        duration_sec,
        freshness_max_ts,
        error_message,
        datetime.now(timezone.utc),
    )]

    df_log = spark.createDataFrame(record, schema=RUN_SCHEMA)
    (
        df_log.write
        .format("delta")
        .mode("append")
        .option("mergeSchema", "true")
        .saveAsTable(obs_table)
    )
    return obs_table