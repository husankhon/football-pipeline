# ============================================================
# utils/helpers.py
#
# Delta helpers that work with catalog table names
# (e.g. "football_silver.matches") instead of ADLS paths.
# ============================================================

import logging
from typing import List

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

logger = logging.getLogger(__name__)


# ── Catalog setup ─────────────────────────────────────────

def create_databases(spark: SparkSession):
    """
    Create Bronze / Silver / Gold databases if they don't exist.
    Call once at the start of the pipeline.
    In Databricks, databases map to folders under dbfs:/user/hive/warehouse/
    — no manual setup needed.
    """
    from config.catalog import DB_BRONZE, DB_SILVER, DB_GOLD
    for db in [DB_BRONZE, DB_SILVER, DB_GOLD]:
        spark.sql(f"CREATE DATABASE IF NOT EXISTS {db}")
        logger.info(f"[catalog] Database ready: {db}")


# ── Delta table helpers ───────────────────────────────────

def table_exists(spark: SparkSession, full_table_name: str) -> bool:
    """
    Check if a catalog table exists.
    full_table_name: e.g. "football_silver.matches"
    """
    db, table = full_table_name.split(".")
    return spark.catalog.tableExists(table, db)


def read_table(spark: SparkSession, full_table_name: str) -> DataFrame:
    """Read a catalog table into a DataFrame."""
    return spark.table(full_table_name)


def append_table(df: DataFrame, full_table_name: str, partition_by: List[str] = None):
    """
    Append rows to a catalog table.
    Creates the table on first run (Bronze uses this — append-only).
    """
    writer = (
        df.write
        .format("delta")
        .mode("append")
        .option("mergeSchema", "true")
    )
    if partition_by:
        writer = writer.partitionBy(*partition_by)
    writer.saveAsTable(full_table_name)
    logger.info(f"[catalog] Appended to {full_table_name}")


def upsert_table(
    spark:           SparkSession,
    df_new:          DataFrame,
    full_table_name: str,
    merge_keys:      List[str],
    partition_by:    List[str] = None,
):
    """
    Upsert (MERGE) into a catalog table.
    Creates table on first run, merges on subsequent runs.
    Silver uses this — safe to re-run, no duplicates.

    full_table_name: e.g. "football_silver.matches"
    merge_keys:      columns to match on, e.g. ["match_id"]
    """
    if table_exists(spark, full_table_name):
        # Table exists — do a MERGE
        dt = DeltaTable.forName(spark, full_table_name)
        merge_condition = " AND ".join(
            [f"target.{k} = source.{k}" for k in merge_keys]
        )
        (
            dt.alias("target")
            .merge(df_new.alias("source"), merge_condition)
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )
        logger.info(f"[catalog] Upserted into {full_table_name} on keys={merge_keys}")
    else:
        # First run — create the table
        writer = (
            df_new.write
            .format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
        )
        if partition_by:
            writer = writer.partitionBy(*partition_by)
        writer.saveAsTable(full_table_name)
        logger.info(f"[catalog] Created new table {full_table_name}")


def overwrite_table(df: DataFrame, full_table_name: str, partition_by: List[str] = None):
    """
    Full overwrite of a catalog table.
    Gold uses this — always reflects latest aggregation.
    """
    writer = (
        df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
    )
    if partition_by:
        writer = writer.partitionBy(*partition_by)
    writer.saveAsTable(full_table_name)
    logger.info(f"[catalog] Overwrote {full_table_name}")


def table_row_count(spark: SparkSession, full_table_name: str) -> int:
    try:
        return spark.table(full_table_name).count()
    except Exception:
        return 0


def optimize_table(spark: SparkSession, full_table_name: str, z_order_cols: List[str] = None):
    """Compact Delta files for faster reads."""
    spark.sql(f"OPTIMIZE {full_table_name}")
    if z_order_cols:
        cols = ", ".join(z_order_cols)
        spark.sql(f"OPTIMIZE {full_table_name} ZORDER BY ({cols})")
    logger.info(f"[catalog] Optimized {full_table_name}")


# ── Audit columns ─────────────────────────────────────────

def add_audit_columns(df: DataFrame, source: str = "") -> DataFrame:
    """Add standard audit columns before writing to any layer."""
    return (
        df
        .withColumn("_ingested_at",   F.current_timestamp())
        .withColumn("_source",        F.lit(source))
        .withColumn("_pipeline_date", F.current_date())
    )


# ── Logging setup ─────────────────────────────────────────

def setup_logging(name: str = "football_pipeline") -> logging.Logger:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
    return logging.getLogger(name)
