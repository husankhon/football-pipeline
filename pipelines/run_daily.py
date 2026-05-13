# ============================================================
# pipelines/run_daily.py
# ============================================================

import logging
from datetime import datetime, date, timedelta

from utils.helpers import create_databases, setup_logging
from ingestion.fetch_to_staging import run as run_ingestion
from bronze.staging_to_bronze   import run as run_bronze
from silver.bronze_to_silver    import run as run_silver
from gold.silver_to_gold        import run as run_gold

logger = setup_logging("pipeline")


def run_pipeline(spark, dbutils, run_date: str = None, skip_ingestion: bool = False):
    from utils.api_client import today_str
    run_date  = run_date or today_str()
    start_ts  = datetime.now()

    logger.info("=" * 55)
    logger.info(f"  FOOTBALL PIPELINE  —  {run_date}")
    logger.info("=" * 55)

    # ── Ensure databases exist (safe to call every run) ───
    create_databases(spark)

    # ── Step 1: Ingestion ─────────────────────────────────
    if skip_ingestion:
        logger.info("[pipeline] Skipping ingestion")
    else:
        t = datetime.now()
        logger.info("[pipeline] ── STEP 1: API → Staging ──")
        run_ingestion(spark, dbutils, run_date=run_date)
        logger.info(f"[pipeline] Step 1 done in {datetime.now() - t}")

    # ── Step 2: Bronze ────────────────────────────────────
    t = datetime.now()
    logger.info("[pipeline] ── STEP 2: Staging → Bronze ──")
    run_bronze(spark, dbutils, run_date=run_date)
    logger.info(f"[pipeline] Step 2 done in {datetime.now() - t}")

    # ── Step 3: Silver ────────────────────────────────────
    t = datetime.now()
    logger.info("[pipeline] ── STEP 3: Bronze → Silver ──")
    run_silver(spark, run_date=run_date)
    logger.info(f"[pipeline] Step 3 done in {datetime.now() - t}")

    # ── Step 4: Gold ──────────────────────────────────────
    t = datetime.now()
    logger.info("[pipeline] ── STEP 4: Silver → Gold ──")
    run_gold(spark)
    logger.info(f"[pipeline] Step 4 done in {datetime.now() - t}")

    logger.info("=" * 55)
    logger.info(f"  DONE — total: {datetime.now() - start_ts}")
    logger.info("=" * 55)


def run_backfill(spark, dbutils, date_from: str, date_to: str):
    start = datetime.strptime(date_from, "%Y-%m-%d").date()
    end   = datetime.strptime(date_to,   "%Y-%m-%d").date()
    dates = [str(start + timedelta(days=i)) for i in range((end - start).days + 1)]

    logger.info(f"[backfill] {len(dates)} dates: {date_from} → {date_to}")

    for d in dates:
        try:
            run_pipeline(spark, dbutils, run_date=d)
        except Exception as e:
            logger.error(f"[backfill] Failed for {d}: {e}", exc_info=True)
            continue
