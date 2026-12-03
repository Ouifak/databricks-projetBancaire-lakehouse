from dataclasses import dataclass, field
from pathlib import Path


@dataclass(frozen=True)
class PipelineConfig:
    # SQL Server source
    sql_server: str = "localhost,1433"
    sql_database: str = "Banque_Databricks"
    sql_schema: str = "banking"
    tables: tuple[str, ...] = ("branches", "customers", "accounts", "transactions")

    # Dossier local d'extraction CSV
    staging_dir: Path = Path("data/staging")

    # Unity Catalog Databricks Free Edition
    catalog: str = "workspace"
    schema: str = "banque_db"
    volume_path: str = "/Volumes/workspace/banque_db/sqlserver_files"

    # Noms des tables cibles
    bronze_prefix: str = "bronze_"
    silver_prefix: str = "silver_"
    gold_prefix: str = "gold_"
    quarantine_table: str = "silver_quarantine"
    observability_table: str = "obs_pipeline_runs"

    # Seuils qualité & observabilité
    max_quarantine_ratio: float = 0.05
    allowed_txn_types: tuple[str, ...] = ("CREDIT", "DEBIT")
    extra_defaults: dict[str, str] = field(default_factory=lambda: {"source_system": "sqlserver.banking"})

    def full_table_name(self, table_name: str) -> str:
        return f"{self.catalog}.{self.schema}.{table_name}"


CONFIG = PipelineConfig()