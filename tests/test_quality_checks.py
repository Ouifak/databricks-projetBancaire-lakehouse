from pyspark.sql import SparkSession

from banking_etl.silver.quality_checks import split_valid_and_quarantine


def test_split_valid_and_quarantine():
    spark = (
        SparkSession.builder
        .master("local[1]")
        .appName("banking-etl-ci-test")
        .getOrCreate()
    )

    data = [
        (1, 100, "CREDIT", 250.0),
        (2, 100, "DEBIT", -10.0),
        (3, None, "INVALID", 50.0),
    ]
    columns = ["txn_id", "account_id", "txn_type", "amount"]
    df = spark.createDataFrame(data, schema=columns)

    valid_df, quarantine_df = split_valid_and_quarantine(
        df,
        required_non_null_cols=["txn_id", "account_id"],
        positive_col="amount",
        allowed_values={"txn_type": {"CREDIT", "DEBIT"}},
    )

    assert valid_df.count() == 1
    assert valid_df.first()["txn_id"] == 1

    assert quarantine_df.count() == 2