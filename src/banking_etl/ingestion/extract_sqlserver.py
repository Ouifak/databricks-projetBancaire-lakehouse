import csv
from datetime import datetime, timezone
from pathlib import Path

import pyodbc

from banking_etl.config import CONFIG


def generate_batch_id() -> str:
    # Identifiant unique basé sur l'heure UTC pour tracer chaque extraction
    return datetime.now(timezone.utc).strftime("batch_%Y%m%d_%H%M%S")


def build_connection_string() -> str:
    return (
        "DRIVER={ODBC Driver 18 for SQL Server};"
        f"SERVER={CONFIG.sql_server};"
        f"DATABASE={CONFIG.sql_database};"
        "Trusted_Connection=yes;"
        "TrustServerCertificate=yes;"
    )


def extract_tables(output_dir: Path | None = None) -> str:
    target_dir = output_dir or CONFIG.staging_dir
    target_dir.mkdir(parents=True, exist_ok=True)
    batch_id = generate_batch_id()

    with pyodbc.connect(build_connection_string()) as conn:
        with conn.cursor() as cursor:
            for table in CONFIG.tables:
                cursor.execute(f"SELECT * FROM {CONFIG.sql_schema}.{table}")
                columns = [col[0] for col in cursor.description] + ["_batch_id"]
                rows = [list(row) + [batch_id] for row in cursor.fetchall()]

                csv_path = target_dir / f"{table}.csv"
                with open(csv_path, "w", newline="", encoding="utf-8") as f:
                    writer = csv.writer(f)
                    writer.writerow(columns)
                    writer.writerows(rows)

                print(f"{table}: {len(rows)} lignes -> {csv_path}")

    return batch_id


if __name__ == "__main__":
    current_batch = extract_tables()
    print(f"Batch terminé : {current_batch}")