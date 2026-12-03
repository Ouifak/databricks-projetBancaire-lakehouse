# Banking Lakehouse Pipeline — Databricks, PySpark & Delta Lake

Pipeline Data Engineering de bout en bout implémentant une **architecture Medallion (Bronze → Silver → Gold)** sur **Databricks**, avec contrôle qualité, gestion des anomalies en quarantaine, table d'observabilité et intégration continue (CI) via GitHub Actions.

---

## Architecture du projet

```text
[Sources CSV / SQL Server]
          │
          ▼  (Databricks Unity Catalog Volume: /Volumes/workspace/banque_db/sqlserver_files)
┌───────────────────┐
│   Couche BRONZE   │  Ingestion brute + métadonnées (_batch_id, _ingested_at)
└─────────┬─────────┘
          │
          ▼  (Typage, déduplication, normalisation & règles qualité)
┌───────────────────┐       ┌────────────────────────┐
│   Couche SILVER   │──────▶│   silver_quarantine    │  Rejets explicites (NULL_ACCOUNT_ID, INVALID_AMOUNT)
└─────────┬─────────┘       └────────────────────────┘
          │
          ▼  (Agrégations métiers & jointures dimensionnelles)
┌───────────────────┐       ┌────────────────────────┐
│    Couche GOLD    │       │   obs_pipeline_runs    │  Suivi d'exécution, volumétrie & statut
└───────────────────┘       └────────────────────────┘