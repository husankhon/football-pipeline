# ============================================================
# bronze/staging_to_bronze.py
#
# LAYER: DBFS Staging  →  Catalog Bronze Tables
#
# Reads raw NDJSON from DBFS and appends to Delta catalog tables.
# Tables live at: football_bronze.matches / standings / scorers
# You can query them directly in Databricks SQL UI.
# ============================================================

import logging
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F

from config.catalog import StagingPaths, BronzeTables
from utils.helpers import (
    append_table, add_audit_columns,
    read_table, table_exists, setup_logging,
)

logger = setup_logging("bronze")


def dbfs_path_exists(dbutils, path: str) -> bool:
    try:
        dbutils.fs.ls(path)
        return True
    except Exception:
        return False


def read_staging(spark: SparkSession, path: str) -> DataFrame:
    """
    Read NDJSON files from DBFS staging path.
    multiLine=False because each line is a full JSON record.
    PERMISSIVE mode captures bad rows in _corrupt_record instead of crashing.
    """
    return (
        spark.read
        .option("multiLine", False)
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", "_corrupt_record")
        .json(path)
    )


def already_loaded(spark: SparkSession, table: str, run_date: str) -> bool:
    """
    Idempotency check — returns True if this run_date was already loaded.
    Prevents double-appending if the pipeline re-runs on the same day.
    """
    if not table_exists(spark, table):
        return False
    count = (
        read_table(spark, table)
        .filter(F.col("_pipeline_date") == run_date)
        .limit(1)
        .count()
    )
    return count > 0


# ── Loaders ───────────────────────────────────────────────

def load_matches_bronze(spark: SparkSession, dbutils, run_date: str):
    staging = StagingPaths.matches(run_date)

    if not dbfs_path_exists(dbutils, staging):
        logger.warning(f"[bronze] No staging matches at {staging}")
        return

    if already_loaded(spark, BronzeTables.matches, run_date):
        logger.info(f"[bronze] Matches already loaded for {run_date}, skipping")
        return

    df = read_staging(spark, staging)
    if df.rdd.isEmpty():
        logger.warning("[bronze] Staging matches is empty")
        return

    df = (
        df
        .withColumn("_run_date", F.lit(run_date))
        .transform(lambda d: add_audit_columns(d, source="football-data.org/matches"))
    )

    # Append to catalog table, partition by _run_date for fast filtering
    append_table(df, BronzeTables.matches, partition_by=["_run_date"])
    logger.info(f"[bronze] Matches loaded for {run_date}: {df.count()} rows")


def load_standings_bronze(spark: SparkSession, dbutils, run_date: str):
    staging = StagingPaths.standings(run_date)

    if not dbfs_path_exists(dbutils, staging):
        logger.warning(f"[bronze] No staging standings at {staging}")
        return

    if already_loaded(spark, BronzeTables.standings, run_date):
        logger.info(f"[bronze] Standings already loaded for {run_date}, skipping")
        return

    df = read_staging(spark, staging)
    if df.rdd.isEmpty():
        return

    df = (
        df
        .withColumn("_run_date", F.lit(run_date))
        .transform(lambda d: add_audit_columns(d, source="football-data.org/standings"))
    )

    append_table(df, BronzeTables.standings, partition_by=["_run_date"])
    logger.info(f"[bronze] Standings loaded for {run_date}")


def load_scorers_bronze(spark: SparkSession, dbutils, run_date: str):
    staging = StagingPaths.scorers(run_date)

    if not dbfs_path_exists(dbutils, staging):
        logger.warning(f"[bronze] No staging scorers at {staging}")
        return

    if already_loaded(spark, BronzeTables.scorers, run_date):
        logger.info(f"[bronze] Scorers already loaded for {run_date}, skipping")
        return

    df = read_staging(spark, staging)
    if df.rdd.isEmpty():
        return

    df = (
        df
        .withColumn("_run_date", F.lit(run_date))
        .transform(lambda d: add_audit_columns(d, source="football-data.org/scorers"))
    )

    append_table(df, BronzeTables.scorers, partition_by=["_run_date"])
    logger.info(f"[bronze] Scorers loaded for {run_date}")


# ── Quality check ─────────────────────────────────────────

def bronze_quality_check(spark: SparkSession):
    print("\n── Bronze Quality Check ──────────────────")
    for name, table in [
        ("matches",   BronzeTables.matches),
        ("standings", BronzeTables.standings),
        ("scorers",   BronzeTables.scorers),
    ]:
        if table_exists(spark, table):
            df     = read_table(spark, table)
            count  = df.count()
            latest = df.agg(F.max("_pipeline_date")).collect()[0][0]
            print(f"  {name:<12} rows={count:>8,}   latest={latest}   table={table}")
        else:
            print(f"  {name:<12} NOT CREATED YET")
    print("─" * 50)


# ── Entry point ───────────────────────────────────────────

def run(spark: SparkSession, dbutils, run_date: str = None):
    from utils.api_client import today_str
    run_date = run_date or today_str()

    logger.info(f"[bronze] Starting bronze load for {run_date}")

    load_matches_bronze(spark,   dbutils, run_date)
    load_standings_bronze(spark, dbutils, run_date)
    load_scorers_bronze(spark,   dbutils, run_date)

    bronze_quality_check(spark)
    logger.info(f"[bronze] Bronze complete for {run_date}")
