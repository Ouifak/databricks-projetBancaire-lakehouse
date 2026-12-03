from banking_etl.config import CONFIG
from banking_etl.gold.build_gold import run_gold


def test_run_gold_kpis(spark, monkeypatch):
    # Remplace workspace.banque_db.<table> par <table> en local pour le test
    monkeypatch.setattr(CONFIG, "full_table_name", lambda name: name)

    customers = spark.createDataFrame(
        [(10, "Sara", "Bennani"), (20, "Youssef", "Alami")],
        schema=["customer_id", "first_name", "last_name"],
    )
    accounts = spark.createDataFrame(
        [(1001, 10), (2001, 20)],
        schema=["account_id", "customer_id"],
    )
    transactions = spark.createDataFrame(
        [
            (1, 1001, "CREDIT", 300.0, "MOBILE"),
            (2, 1001, "DEBIT", 100.0, "ATM"),
            (3, 2001, "CREDIT", 200.0, "  "),
        ],
        schema=["txn_id", "account_id", "txn_type", "amount", "channel"],
    )

    customers.createOrReplaceTempView("silver_customers")
    accounts.createOrReplaceTempView("silver_accounts")
    transactions.createOrReplaceTempView("silver_transactions")

    run_gold(spark)

    kpi = spark.table("gold_kpi_global").first()
    assert kpi["nombre_transactions"] == 3
    assert float(kpi["montant_total"]) == 600.0
    assert float(kpi["montant_moyen"]) == 200.0
    assert kpi["nombre_clients_actifs"] == 2

    top_clients = spark.table("gold_top_clients").collect()
    assert top_clients[0]["customer_id"] == 10
    assert float(top_clients[0]["montant_total"]) == 400.0

    canaux = {r["channel"]: r["nombre_transactions"] for r in spark.table("gold_transactions_par_canal").collect()}
    assert canaux["UNKNOWN"] == 1
    assert canaux["MOBILE"] == 1
    assert canaux["ATM"] == 1

    types = {r["txn_type"]: float(r["montant_total"]) for r in spark.table("gold_analyse_credit_debit").collect()}
    assert types["CREDIT"] == 500.0
    assert types["DEBIT"] == 100.0