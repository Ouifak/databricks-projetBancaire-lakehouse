from pyspark.sql import SparkSession

from banking_etl.config import CONFIG


def run_gold(spark: SparkSession) -> dict[str, str]:
    silver_tx = CONFIG.full_table_name(f"{CONFIG.silver_prefix}transactions")
    silver_acc = CONFIG.full_table_name(f"{CONFIG.silver_prefix}accounts")
    silver_cust = CONFIG.full_table_name(f"{CONFIG.silver_prefix}customers")

    gold_kpi_global = CONFIG.full_table_name(f"{CONFIG.gold_prefix}kpi_global")
    gold_top_clients = CONFIG.full_table_name(f"{CONFIG.gold_prefix}top_clients")
    gold_par_canal = CONFIG.full_table_name(f"{CONFIG.gold_prefix}transactions_par_canal")
    gold_credit_debit = CONFIG.full_table_name(f"{CONFIG.gold_prefix}analyse_credit_debit")

    # 1. KPI globaux : nombre total, montant total, montant moyen, clients actifs
    spark.sql(f"""
        CREATE OR REPLACE TABLE {gold_kpi_global} AS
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

    # 2. Top 10 clients par montant total
    spark.sql(f"""
        CREATE OR REPLACE TABLE {gold_top_clients} AS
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

    # 3. Analyse par canal
    spark.sql(f"""
        CREATE OR REPLACE TABLE {gold_par_canal} AS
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

    # 4. Analyse CREDIT / DEBIT (et écart net)
    spark.sql(f"""
        CREATE OR REPLACE TABLE {gold_credit_debit} AS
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
        "kpi_global": gold_kpi_global,
        "top_clients": gold_top_clients,
        "par_canal": gold_par_canal,
        "credit_debit": gold_credit_debit,
    }


if __name__ == "__main__":
    spark_session = SparkSession.builder.getOrCreate()
    tables = run_gold(spark_session)
    for name, fqn in tables.items():
        print(f"Gold OK ({name}) : {fqn}")