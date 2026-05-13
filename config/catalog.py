# ============================================================
# config/catalog.py
#
# All catalog database names, table names, and DBFS staging
# paths in one place. Replaces paths.py entirely.
#
# Structure:
#   Staging  → DBFS            dbfs:/football_pipeline/staging/
#   Bronze   → Catalog DB      football_bronze.matches etc.
#   Silver   → Catalog DB      football_silver.matches etc.
#   Gold     → Catalog DB      football_gold.league_table etc.
#
# DBFS is the built-in Databricks filesystem — no external
# storage account or credentials needed.
# ============================================================

# ── DBFS root for staging (raw JSON files) ────────────────
# dbfs:/ is mounted automatically in every Databricks workspace
STAGING_ROOT = "dbfs:/football_pipeline/staging"

# ── Catalog database names ────────────────────────────────
DB_BRONZE = "football_bronze"
DB_SILVER = "football_silver"
DB_GOLD   = "football_gold"


# ── Staging paths (DBFS) ──────────────────────────────────
# Returns the DBFS path where raw JSON files are written

class StagingPaths:
    @staticmethod
    def matches(date_str: str)      -> str:
        return f"{STAGING_ROOT}/matches/{date_str}"

    @staticmethod
    def standings(date_str: str)    -> str:
        return f"{STAGING_ROOT}/standings/{date_str}"

    @staticmethod
    def scorers(date_str: str)      -> str:
        return f"{STAGING_ROOT}/scorers/{date_str}"


# ── Catalog table names ───────────────────────────────────
# Use as:  spark.table(BronzeTables.matches)
#          df.write.saveAsTable(BronzeTables.matches)

class BronzeTables:
    matches   = f"{DB_BRONZE}.matches"
    standings = f"{DB_BRONZE}.standings"
    scorers   = f"{DB_BRONZE}.scorers"


class SilverTables:
    matches   = f"{DB_SILVER}.matches"
    standings = f"{DB_SILVER}.standings"
    scorers   = f"{DB_SILVER}.scorers"


class GoldTables:
    league_table  = f"{DB_GOLD}.league_table"
    top_scorers   = f"{DB_GOLD}.top_scorers"
    match_results = f"{DB_GOLD}.match_results"
    team_form     = f"{DB_GOLD}.team_form"
    head_to_head  = f"{DB_GOLD}.head_to_head_summary"
