from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from banking_etl.bronze.ingest_bronze import write_bronze_table
from banking_etl.config import CONFIG
from banking_etl.silver.clean_silver import clean_strings_and_types, deduplicate_records
from banking_etl.silver.quality_checks import split_valid_and_quarantine

TABLE_SPECS: dict[str, dict] = {
    "branches": {
        "keys": ["branch_code"],
        "types": {"created_at": "TIMESTAMP"},
        "required": ["branch_code", "branch_name", "city", "state"],
        "positive_col": None,
        "allowed": None,
    },
    "customers": {
        "keys": ["customer_id"],
        "types": {
            "customer_id": "INT",
            "date_of_birth": "DATE",
            "created_at": "TIMESTAMP",
            "updated_at": "TIMESTAMP",
        },
        "required": ["customer_id", "first_name", "last_name", "branch_code"],
        "positive_col": None,
        "allowed": None,
    },
    "accounts": {
        "keys": ["account_id"],
        "types": {
            "account_id": "BIGINT",
            "customer_id": "INT",
            "balance": "DECIMAL(18,2)",
            "opened_date": "DATE",
            "created_at": "TIMESTAMP",
            "updated_at": "TIMESTAMP",
        },
        "required": ["account_id", "customer_id", "branch_code"],
        "positive_col": None,
        "allowed": None,
    },
    "transactions": {
        "keys": ["txn_id"],
        "types": {
            "txn_id": "BIGINT",
            "account_id": "BIGINT",
            "amount": "DECIMAL(18,2)",
            "txn_timestamp": "TIMESTAMP",
            "created_at": "TIMESTAMP",
        },
        "required": ["txn_id", "account_id", "txn_type"],
        "positive_col": "amount",
        "allowed": {"txn_type": set(CONFIG.allowed_txn_types)},
    },
}


def process_silver_table(spark: SparkSession, table_name: str) -> dict[str, int]:
    spec = TABLE_SPECS[table_name]
    bronze_fqn = CONFIG.full_table_name(f"{CONFIG.bronze_prefix}{table_name}")
    silver_fqn = CONFIG.full_table_name(f"{CONFIG.silver_prefix}{table_name}")
    quarantine_fqn = CONFIG.full_table_name(CONFIG.quarantine_table)

    df_bronze = spark.read.table(bronze_fqn)
    rows_read = df_bronze.count()

    df_cleaned = clean_strings_and_types(df_bronze, spec["types"])
    df_dedup = deduplicate_records(df_cleaned, key_cols=spec["keys"])

    valid_df, quarantine_df = split_valid_and_quarantine(
        df_dedup,
        required_non_null_cols=spec["required"],
        positive_col=spec["positive_col"],
        allowed_values=spec["allowed"],
    )

    # Normalise la casse de txn_type si présent sur les lignes valides
    if "txn_type" in valid_df.columns:
        valid_df = valid_df.withColumn("txn_type", F.upper(F.col("txn_type")))

    # Écrit les lignes valides en Silver
    (
        valid_df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(silver_fqn)
    )

    # Enrichit et écrit les lignes rejetées dans la table commune de quarantaine
    quarantine_enriched: DataFrame = (
        quarantine_df
        .withColumn("_source_table", F.lit(table_name))
        .withColumn(
            "_raw_record_json",
            F.to_json(F.struct(*[c for c in quarantine_df.columns if not c.startswith("_")])),
        )
        .select("_source_table", "_rejection_reason", "_quarantined_at", "_raw_record_json")
    )

    (
        quarantine_enriched.write
        .format("delta")
        .mode("append")
        .saveAsTable(quarantine_fqn)
    )

    return {
        "rows_read": rows_read,
        "rows_written": valid_df.count(),
        "rows_quarantined": quarantine_df.count(),
    }


def run_silver(spark: SparkSession) -> dict[str, dict[str, int]]:
    metrics: dict[str, dict[str, int]] = {}
    for table_name in CONFIG.tables:
        metrics[table_name] = process_silver_table(spark, table_name)
        print(f"Silver OK ({table_name}) : {metrics[table_name]}")
    return metrics


if __name__ == "__main__":
    spark_session = SparkSession.builder.getOrCreate()
    run_silver(spark_session)