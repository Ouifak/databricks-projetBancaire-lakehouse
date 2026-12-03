from banking_etl.config import CONFIG


def test_full_table_name():
    assert CONFIG.full_table_name("silver_transactions") == "workspace.banque_db.silver_transactions"


def test_configured_tables():
    assert set(CONFIG.tables) == {"branches", "customers", "accounts", "transactions"}
    assert set(CONFIG.allowed_txn_types) == {"CREDIT", "DEBIT"}