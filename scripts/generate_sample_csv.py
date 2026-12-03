import csv
from datetime import UTC, datetime
from pathlib import Path

batch_id = datetime.now(UTC).strftime("batch_%Y%m%d_%H%M%S")
out_dir = Path("data/staging")
out_dir.mkdir(parents=True, exist_ok=True)


def write_csv(filename: str, headers: list[str], rows: list[list[object]]) -> None:
    path = out_dir / filename
    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(headers + ["_batch_id"])
        for r in rows:
            writer.writerow(list(r) + [batch_id])
    print(f"{filename}: {len(rows)} lignes -> {path}")


write_csv(
    "branches.csv",
    ["branch_id", "branch_name", "city"],
    [
        [1, "Agence Agdal", "Rabat"],
        [2, "Agence Maarif", "Casablanca"],
    ],
)

write_csv(
    "customers.csv",
    ["customer_id", "first_name", "last_name", "email", "branch_id"],
    [
        [10, "Sara", "Bennani", "sara.bennani@example.com", 1],
        [20, "Youssef", "Alami", "youssef.alami@example.com", 2],
        [30, "Nadia", "Tazi", "nadia.tazi@example.com", 1],
    ],
)

write_csv(
    "accounts.csv",
    ["account_id", "customer_id", "account_type", "balance"],
    [
        [1001, 10, "COURANT", 12500.00],
        [1002, 10, "EPARGNE", 48000.00],
        [2001, 20, "COURANT", 8300.50],
        [3001, 30, "COURANT", 15200.00],
    ],
)

write_csv(
    "transactions.csv",
    ["txn_id", "account_id", "txn_type", "amount", "channel", "txn_timestamp"],
    [
        [1, 1001, "CREDIT", 1500.00, "MOBILE", "2026-11-10 09:30:00"],
        [2, 1001, "DEBIT", 350.00, "POS", "2026-11-11 14:15:00"],
        [3, 2001, "CREDIT", 2200.00, "WEB", "2026-11-12 11:00:00"],
        [4, 3001, "DEBIT", -50.00, "ATM", "2026-11-13 16:45:00"],
        [5, None, "CREDIT", 500.00, "MOBILE", "2026-11-14 08:20:00"],
    ],
)
