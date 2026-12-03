from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def split_valid_and_quarantine(
    df: DataFrame,
    required_non_null_cols: list[str],
    positive_col: str | None = None,
    allowed_values: dict[str, set[str]] | None = None,
) -> tuple[DataFrame, DataFrame]:
    reasons = []

    for col_name in required_non_null_cols:
        reasons.append(
            F.when(F.col(col_name).isNull(), F.lit(f"{col_name}_is_null"))
        )

    if positive_col is not None:
        reasons.append(
            F.when(
                F.col(positive_col).isNull() | (F.col(positive_col) <= 0),
                F.lit(f"{positive_col}_must_be_positive"),
            )
        )

    if allowed_values:
        for col_name, valid_set in allowed_values.items():
            upper_set = [v.upper() for v in valid_set]
            reasons.append(
                F.when(
                    F.col(col_name).isNull() | (~F.upper(F.col(col_name)).isin(upper_set)),
                    F.lit(f"{col_name}_invalid_value"),
                )
            )

    # Concatène tous les motifs d'erreur trouvés sur la ligne
    error_expr = F.concat_ws(", ", *reasons) if reasons else F.lit("")

    tagged_df = df.withColumn(
        "_rejection_reason",
        F.when(error_expr == "", F.lit(None).cast("string")).otherwise(error_expr),
    )

    valid_df = tagged_df.filter(F.col("_rejection_reason").isNull()).drop("_rejection_reason")

    quarantine_df = (
        tagged_df.filter(F.col("_rejection_reason").isNotNull())
        .withColumn("_quarantined_at", F.current_timestamp())
    )

    return valid_df, quarantine_df