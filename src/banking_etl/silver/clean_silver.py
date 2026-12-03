from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window


def clean_strings_and_types(df: DataFrame, type_map: dict[str, str]) -> DataFrame:
    result = df

    # Supprime les espaces inutiles au début et à la fin des chaînes
    for col_name, dtype in result.dtypes:
        if dtype == "string":
            result = result.withColumn(col_name, F.trim(F.col(col_name)))

    # Convertit les colonnes vers leur type cible sans faire planter le job si la valeur est invalide
    for col_name, target_type in type_map.items():
        if col_name in result.columns:
            result = result.withColumn(
                col_name,
                F.expr(f"try_cast(`{col_name}` AS {target_type})"),
            )

    return result.withColumn("_cleaned_at", F.current_timestamp())


def deduplicate_records(
    df: DataFrame,
    key_cols: list[str],
    order_col: str = "_ingested_at",
) -> DataFrame:
    # Garde la ligne la plus récente selon order_col pour chaque clé
    window_spec = Window.partitionBy(*key_cols).orderBy(F.col(order_col).desc())

    return (
        df.withColumn("_row_num", F.row_number().over(window_spec))
        .filter(F.col("_row_num") == 1)
        .drop("_row_num")
    )