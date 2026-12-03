from datetime import datetime

from banking_etl.silver.clean_silver import clean_strings_and_types, deduplicate_records


def test_clean_strings_and_types(spark):
    data = [
        (" 101 ", " 250.50 ", " credit "),
        (" 102 ", "not_a_number", " DEBIT "),
    ]
    df = spark.createDataFrame(data, schema=["txn_id", "amount", "txn_type"])

    cleaned = clean_strings_and_types(
        df,
        type_map={"txn_id": "BIGINT", "amount": "DECIMAL(18,2)"},
    )
    rows = {r["txn_id"]: r for r in cleaned.collect()}

    assert float(rows[101]["amount"]) == 250.50
    assert rows[101]["txn_type"] == "credit"
    assert rows[102]["amount"] is None
    assert "_cleaned_at" in cleaned.columns


def test_deduplicate_records_keeps_latest(spark):
    data = [
        (1, 100.0, datetime(2026, 12, 1, 10, 0, 0)),
        (1, 200.0, datetime(2026, 12, 1, 12, 0, 0)),
        (2, 50.0, datetime(2026, 12, 1, 9, 0, 0)),
    ]
    df = spark.createDataFrame(data, schema=["txn_id", "amount", "_ingested_at"])

    dedup = deduplicate_records(df, key_cols=["txn_id"], order_col="_ingested_at")
    rows = {r["txn_id"]: r["amount"] for r in dedup.collect()}

    assert len(rows) == 2
    assert rows[1] == 200.0
    assert rows[2] == 50.0