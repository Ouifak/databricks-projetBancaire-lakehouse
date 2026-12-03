import argparse
import time

from pyspark.sql import SparkSession

from banking_etl.bronze.ingest_bronze import run_bronze
from banking_etl.config import CONFIG
from banking_etl.gold.build_gold import run_gold
from banking_etl.observability.tracker import generate_run_id, get_max_timestamp, log_step_run
from banking_etl.silver.write_silver import run_silver


def run_stage(spark: SparkSession, stage: str, run_id: str) -> None:
    start = time.perf_counter()
    try:
        if stage == "bronze":
            run_bronze(spark)
            log_step_run(
                spark=spark,
                run_id=run_id,
                layer="bronze",
                table_name="all_tables",
                status="SUCCESS",
                start_time=start,
            )
        elif stage == "silver":
            metrics = run_silver(spark)
            total_read = sum(m["rows_read"] for m in metrics.values())
            total_written = sum(m["rows_written"] for m in metrics.values())
            total_quarantined = sum(m["rows_quarantined"] for m in metrics.values())
            tx_fqn = CONFIG.full_table_name(f"{CONFIG.silver_prefix}transactions")
            freshness = get_max_timestamp(spark, tx_fqn, "txn_timestamp")
            status = "WARN" if total_quarantined > 0 else "SUCCESS"
            log_step_run(
                spark=spark,
                run_id=run_id,
                layer="silver",
                table_name="all_tables",
                status=status,
                start_time=start,
                rows_read=total_read,
                rows_written=total_written,
                rows_quarantined=total_quarantined,
                freshness_max_ts=freshness,
            )
        elif stage == "gold":
            run_gold(spark)
            tx_fqn = CONFIG.full_table_name(f"{CONFIG.silver_prefix}transactions")
            freshness = get_max_timestamp(spark, tx_fqn, "txn_timestamp")
            log_step_run(
                spark=spark,
                run_id=run_id,
                layer="gold",
                table_name="gold_kpi_suite",
                status="SUCCESS",
                start_time=start,
                freshness_max_ts=freshness,
            )
        else:
            raise ValueError(f"Étape inconnue : {stage}")
    except Exception as exc:
        log_step_run(
            spark=spark,
            run_id=run_id,
            layer=stage,
            table_name="all_tables",
            status="FAILED",
            start_time=start,
            error_message=str(exc),
        )
        raise


def main() -> None:
    parser = argparse.ArgumentParser(description="Exécute une étape du Banking Lakehouse.")
    parser.add_argument(
        "--stage",
        required=True,
        choices=["bronze", "silver", "gold", "all"],
        help="Étape à exécuter",
    )
    parser.add_argument("--run-id", default=None, help="Identifiant de run partagé")
    args = parser.parse_args()

    spark = SparkSession.builder.getOrCreate()
    run_id = args.run_id or generate_run_id()

    stages = ["bronze", "silver", "gold"] if args.stage == "all" else [args.stage]
    for st in stages:
        run_stage(spark, st, run_id)


if __name__ == "__main__":
    main()