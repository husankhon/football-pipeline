# ============================================================
# ingestion/fetch_to_staging.py
#
# LAYER: API  →  DBFS Staging
#
# Calls football-data.org and saves raw JSON to DBFS.
# DBFS (dbfs:/) is built into every Databricks workspace —
# no external storage account needed.
# ============================================================

import json
import logging
from datetime import date

from config.settings import COMPETITIONS, MATCH_LOOKBACK_DAYS, SECRET_SCOPE, SECRET_API_KEY
from config.catalog import StagingPaths
from utils.api_client import FootballApiClient, today_str, lookback_date_str
from utils.helpers import setup_logging

logger = setup_logging("ingestion")


def save_to_staging(spark, dbutils, data: list, dbfs_path: str, filename: str):
    """
    Saves list of dicts as NDJSON to DBFS.

    DBFS write flow:
      1. Convert records to newline-delimited JSON string
      2. Parallelize into a 1-partition RDD (so Spark writes it)
      3. saveAsTextFile writes directly to dbfs:/ path

    The file lands at: dbfs_path/filename/part-00000
    (Spark always writes into a folder, even for 1 file)
    """
    # Create the target folder if it doesn't exist
    dbutils.fs.mkdirs(dbfs_path)

    ndjson_str = "\n".join(json.dumps(record, default=str) for record in data)

    # Write via Spark so it uses DBFS natively
    (
        spark.sparkContext
        .parallelize([ndjson_str], 1)       # 1 partition = 1 output file
        .saveAsTextFile(f"{dbfs_path}/{filename}")
    )

    logger.info(f"[staging] Saved {len(data)} records → {dbfs_path}/{filename}")


def ingest_matches(spark, dbutils, client: FootballApiClient, run_date: str):
    date_from = lookback_date_str(MATCH_LOOKBACK_DAYS)
    date_to   = run_date
    path      = StagingPaths.matches(run_date)

    for code in COMPETITIONS:
        try:
            logger.info(f"[ingestion] Fetching matches: {code} ({date_from} → {date_to})")
            matches = client.get_matches(code, date_from=date_from, date_to=date_to)

            if not matches:
                logger.warning(f"[ingestion] No matches for {code}")
                continue

            save_to_staging(spark, dbutils, matches, path, f"{code}_matches")

        except Exception as e:
            # One competition failing does not stop the others
            logger.error(f"[ingestion] Failed {code}: {e}", exc_info=True)


def ingest_standings(spark, dbutils, client: FootballApiClient, run_date: str):
    path = StagingPaths.standings(run_date)

    for code in COMPETITIONS:
        try:
            logger.info(f"[ingestion] Fetching standings: {code}")
            standings = client.get_standings(code)

            flat_rows = []
            for table_group in standings:
                flat_rows.extend(table_group.get("table", []))

            if not flat_rows:
                continue

            save_to_staging(spark, dbutils, flat_rows, path, f"{code}_standings")

        except Exception as e:
            logger.error(f"[ingestion] Failed standings {code}: {e}", exc_info=True)


def ingest_scorers(spark, dbutils, client: FootballApiClient, run_date: str):
    path = StagingPaths.scorers(run_date)

    for code in COMPETITIONS:
        try:
            logger.info(f"[ingestion] Fetching scorers: {code}")
            scorers = client.get_top_scorers(code, limit=50)

            if not scorers:
                continue

            save_to_staging(spark, dbutils, scorers, path, f"{code}_scorers")

        except Exception as e:
            logger.error(f"[ingestion] Failed scorers {code}: {e}", exc_info=True)


# ── Entry point ───────────────────────────────────────────

def run(spark, dbutils, run_date: str = None):
    run_date = run_date or today_str()
    logger.info(f"[ingestion] Starting run for {run_date}")

    client = FootballApiClient(dbutils)

    ingest_matches(spark,   dbutils, client, run_date)
    ingest_standings(spark, dbutils, client, run_date)
    ingest_scorers(spark,   dbutils, client, run_date)

    logger.info(f"[ingestion] Done for {run_date}")
