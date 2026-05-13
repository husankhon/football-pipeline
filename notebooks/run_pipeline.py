# ============================================================
# notebooks/run_pipeline.py
#
# Paste this into a Databricks notebook cell by cell.
# Attach to your cluster and click Run All.
# ============================================================


# ── Cell 1 — Install dependencies ────────────────────────
# %pip install requests


# ── Cell 2 — Add project to Python path ──────────────────
import sys
# Update this path to match where your repo lives in Databricks
sys.path.insert(0, "/Workspace/Repos/YOUR_USERNAME/football-pipeline")


# ── Cell 3 — Optional date widget (for scheduled Jobs) ───
dbutils.widgets.text("run_date", "", "Run Date (YYYY-MM-DD, blank = today)")
try:
    run_date = dbutils.widgets.get("run_date") or None
except Exception:
    run_date = None
print(f"Run date: {run_date or 'today'}")


# ── Cell 4 — Run the full pipeline ───────────────────────
from pipelines.run_daily import run_pipeline
run_pipeline(spark, dbutils, run_date=run_date)


# ============================================================
# notebooks/explore_data.py
#
# Exploration notebook — run after the pipeline to check results.
# ============================================================


# ── Cell 1 — Premier League table ────────────────────────
df_table = spark.table("football_gold.league_table")
display(
    df_table
    .filter(df_table.competition_code == "PL")
    .orderBy("position")
)


# ── Cell 2 — Top 5 scorers per competition ────────────────
df_scorers = spark.table("football_gold.top_scorers")
display(
    df_scorers
    .filter(df_scorers.rank_in_competition <= 5)
    .orderBy("competition_code", "rank_in_competition")
)


# ── Cell 3 — Recent Premier League results ────────────────
from pyspark.sql import functions as F
df_results = spark.table("football_gold.match_results")
display(
    df_results
    .filter(df_results.competition_code == "PL")
    .orderBy(F.col("match_date").desc())
    .limit(10)
)


# ── Cell 4 — Team form table ─────────────────────────────
df_form = spark.table("football_gold.team_form")
display(
    df_form
    .filter(df_form.competition_code == "PL")
    .orderBy(F.col("pts_last_5").desc())
)


# ── Cell 5 — All available tables in each database ────────
print("=== BRONZE ===")
spark.sql("SHOW TABLES IN football_bronze").show()

print("=== SILVER ===")
spark.sql("SHOW TABLES IN football_silver").show()

print("=== GOLD ===")
spark.sql("SHOW TABLES IN football_gold").show()


# ── Cell 6 — Time travel (see data from a past date) ──────
df_past = (
    spark.read
    .format("delta")
    .option("timestampAsOf", "2026-05-01")
    .table("football_gold.league_table")
)
display(df_past.filter(df_past.competition_code == "PL").orderBy("position"))


# ── Cell 7 — Raw SQL (works in Databricks SQL too) ────────
# You can also run these directly in Databricks SQL editor:

# SELECT * FROM football_gold.league_table WHERE competition_code = 'PL' ORDER BY position;
# SELECT * FROM football_gold.top_scorers WHERE competition_code = 'PL' ORDER BY rank_in_competition;
# SELECT home_team_name, away_team_name, goals_home_ft, goals_away_ft
#   FROM football_gold.match_results
#  WHERE competition_code = 'PL'
#  ORDER BY match_date DESC
#  LIMIT 20;
