from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from banking_etl.config import CONFIG


def read_csv_from_volume(spark: SparkSession, table_name: str) -> DataFrame:
    file_path = f"{CONFIG.volume_path}/{table_name}.csv"

    return (
        spark.read
        .option("header", True)
        .csv(file_path)
        .withColumn("_source_system", F.lit("sqlserver.banking"))
        .withColumn("_source_table", F.lit(table_name))
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_ingested_at", F.current_timestamp())
    )


def write_bronze_table(df: DataFrame, table_name: str) -> str:
    target_table = CONFIG.full_table_name(f"{CONFIG.bronze_prefix}{table_name}")

    (
        df.write
        .format("delta")
        .mode("append")
        .saveAsTable(target_table)
    )

    return target_table


def run_bronze(spark: SparkSession) -> dict[str, str]:
    written_tables: dict[str, str] = {}

    for table_name in CONFIG.tables:
        df_bronze = read_csv_from_volume(spark, table_name)
        table_fqn = write_bronze_table(df_bronze, table_name)
        written_tables[table_name] = table_fqn
        print(f"Bronze OK : {table_fqn}")

    return written_tables


if __name__ == "__main__":
    spark_session = SparkSession.builder.getOrCreate()
    run_bronze(spark_session)