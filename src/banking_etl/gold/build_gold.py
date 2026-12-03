from pyspark.sql import DataFrame, SparkSession

from banking_etl.config import CONFIG


def compute_gold_tables(
    spark: SparkSession,
    silver_tx: str,
    silver_acc: str,
    silver_cust: str,
) -> dict[str, DataFrame]:
    kpi_global = spark.sql(f"""
        SELECT
            COUNT(t.txn_id) AS nombre_transactions,
            ROUND(COALESCE(SUM(t.amount), 0), 2) AS montant_total,
            ROUND(COALESCE(AVG(t.amount), 0), 2) AS montant_moyen,
            COUNT(DISTINCT a.customer_id) AS nombre_clients_actifs,
            CURRENT_TIMESTAMP() AS _built_at
        FROM {silver_tx} t
        INNER JOIN {silver_acc} a
            ON t.account_id = a.account_id
    """)

    top_clients = spark.sql(f"""
        SELECT
            c.customer_id,
            c.first_name,
            c.last_name,
            COUNT(t.txn_id) AS nombre_transactions,
            ROUND(SUM(t.amount), 2) AS montant_total,
            CURRENT_TIMESTAMP() AS _built_at
        FROM {silver_tx} t
        INNER JOIN {silver_acc} a
            ON t.account_id = a.account_id
        INNER JOIN {silver_cust} c
            ON a.customer_id = c.customer_id
        GROUP BY
            c.customer_id,
            c.first_name,
            c.last_name
        ORDER BY montant_total DESC
        LIMIT 10
    """)

    par_canal = spark.sql(f"""
        SELECT
            COALESCE(NULLIF(TRIM(channel), ''), 'UNKNOWN') AS channel,
            COUNT(txn_id) AS nombre_transactions,
            ROUND(SUM(amount), 2) AS montant_total,
            ROUND(AVG(amount), 2) AS montant_moyen,
            CURRENT_TIMESTAMP() AS _built_at
        FROM {silver_tx}
        GROUP BY COALESCE(NULLIF(TRIM(channel), ''), 'UNKNOWN')
        ORDER BY montant_total DESC
    """)

    credit_debit = spark.sql(f"""
        SELECT
            txn_type,
            COUNT(txn_id) AS nombre_transactions,
            ROUND(SUM(amount), 2) AS montant_total,
            ROUND(AVG(amount), 2) AS montant_moyen,
            CURRENT_TIMESTAMP() AS _built_at
        FROM {silver_tx}
        GROUP BY txn_type
        ORDER BY montant_total DESC
    """)

    return {
        "kpi_global": kpi_global,
        "top_clients": top_clients,
        "transactions_par_canal": par_canal,
        "analyse_credit_debit": credit_debit,
    }


def run_gold(spark: SparkSession) -> dict[str, str]:
    silver_tx = CONFIG.full_table_name(f"{CONFIG.silver_prefix}transactions")
    silver_acc = CONFIG.full_table_name(f"{CONFIG.silver_prefix}accounts")
    silver_cust = CONFIG.full_table_name(f"{CONFIG.silver_prefix}customers")

    tables_df = compute_gold_tables(spark, silver_tx, silver_acc, silver_cust)
    written_tables: dict[str, str] = {}

    for logical_name, df in tables_df.items():
        target_fqn = CONFIG.full_table_name(f"{CONFIG.gold_prefix}{logical_name}")
        (
            df.write
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .saveAsTable(target_fqn)
        )
        written_tables[logical_name] = target_fqn

    return written_tables


if __name__ == "__main__":
    spark_session = SparkSession.builder.getOrCreate()
    tables = run_gold(spark_session)
    for name, fqn in tables.items():
        print(f"Gold OK ({name}) : {fqn}")