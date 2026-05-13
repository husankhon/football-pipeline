# ============================================================
# gold/silver_to_gold.py
#
# LAYER: Catalog Silver  →  Catalog Gold
#
# All 5 Gold tables are overwritten on each run —
# they always reflect the latest state of Silver.
# ============================================================

import logging
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from config.catalog import SilverTables, GoldTables
from utils.helpers import (
    overwrite_table, add_audit_columns,
    read_table, setup_logging,
)

logger = setup_logging("gold")


# ── 1. League Table ───────────────────────────────────────

def build_league_table(spark: SparkSession) -> DataFrame:
    """Current standings — latest snapshot per competition."""
    df = read_table(spark, SilverTables.standings)

    # Get the most recent run_date per competition
    latest = (
        df.filter(F.col("table_type") == "TOTAL")
          .groupBy("competition_code")
          .agg(F.max("_run_date").alias("latest_date"))
    )

    df_out = (
        df
        .filter(F.col("table_type") == "TOTAL")
        .join(latest, on="competition_code")
        .filter(F.col("_run_date") == F.col("latest_date"))
        .drop("latest_date")
        .select(
            "competition_name", "competition_code",
            "position", "team_name", "team_tla",
            "played", "won", "drawn", "lost", "points",
            "goals_for", "goals_against", "goal_difference",
            "points_per_game", "win_pct", "goals_per_game",
            "last_5_form", "_run_date",
        )
        .orderBy("competition_code", "position")
    )

    return add_audit_columns(df_out, source="gold/league_table")


# ── 2. Top Scorers ────────────────────────────────────────

def build_top_scorers(spark: SparkSession, top_n: int = 20) -> DataFrame:
    """Top N scorers per competition, latest snapshot."""
    df = read_table(spark, SilverTables.scorers)

    latest = (
        df.groupBy("competition_code")
          .agg(F.max("_run_date").alias("latest_date"))
    )

    window = Window.partitionBy("competition_code").orderBy(F.col("goals").desc())

    df_out = (
        df
        .join(latest, on="competition_code")
        .filter(F.col("_run_date") == F.col("latest_date"))
        .drop("latest_date")
        .withColumn("rank_in_competition", F.rank().over(window))
        .filter(F.col("rank_in_competition") <= top_n)
        .select(
            "competition_name", "competition_code",
            "rank_in_competition", "player_name",
            "nationality", "age", "position",
            "team_name", "goals", "assists",
            "penalties", "non_penalty_goals",
            "goal_contributions", "_run_date",
        )
        .orderBy("competition_code", "rank_in_competition")
    )

    return add_audit_columns(df_out, source="gold/top_scorers")


# ── 3. Match Results ──────────────────────────────────────

def build_match_results(spark: SparkSession) -> DataFrame:
    """All finished matches — flat, analytics-ready."""
    df_out = (
        read_table(spark, SilverTables.matches)
        .filter(F.col("is_finished") == True)
        .select(
            "match_id", "match_date",
            "competition_name", "competition_code",
            "season_id", "matchday", "stage",
            "home_team_name", "home_team_tla",
            "away_team_name", "away_team_tla",
            "goals_home_ft", "goals_away_ft",
            "goals_home_ht", "goals_away_ht",
            "total_goals", "goal_diff_home",
            "result_label", "referee_name",
        )
        .orderBy("competition_code", "match_date")
    )

    return add_audit_columns(df_out, source="gold/match_results")


# ── 4. Team Form ──────────────────────────────────────────

def build_team_form(spark: SparkSession) -> DataFrame:
    """Rolling form — last 5 and last 10 results per team."""
    df_matches = (
        read_table(spark, SilverTables.matches)
        .filter(F.col("is_finished") == True)
    )

    # Build home perspective
    df_home = df_matches.select(
        F.col("competition_code"),
        F.col("home_team_id").alias("team_id"),
        F.col("home_team_name").alias("team_name"),
        F.col("match_date"),
        F.col("goals_home_ft").alias("gf"),
        F.col("goals_away_ft").alias("ga"),
        F.when(F.col("result_label") == "H", 3)
         .when(F.col("result_label") == "D", 1)
         .otherwise(0).alias("points_earned"),
        F.when(F.col("result_label") == "H", "W")
         .when(F.col("result_label") == "D", "D")
         .otherwise("L").alias("result"),
    )

    # Build away perspective
    df_away = df_matches.select(
        F.col("competition_code"),
        F.col("away_team_id").alias("team_id"),
        F.col("away_team_name").alias("team_name"),
        F.col("match_date"),
        F.col("goals_away_ft").alias("gf"),
        F.col("goals_home_ft").alias("ga"),
        F.when(F.col("result_label") == "A", 3)
         .when(F.col("result_label") == "D", 1)
         .otherwise(0).alias("points_earned"),
        F.when(F.col("result_label") == "A", "W")
         .when(F.col("result_label") == "D", "D")
         .otherwise("L").alias("result"),
    )

    df_all = df_home.union(df_away)

    # Row number per team ordered by most recent
    row_win = Window.partitionBy("competition_code", "team_id") \
                    .orderBy(F.col("match_date").desc())

    df_form = (
        df_all
        .withColumn("row_num", F.row_number().over(row_win))
        .filter(F.col("row_num") <= 10)
        .groupBy("competition_code", "team_id", "team_name")
        .agg(
            F.sum(F.when(F.col("row_num") <= 5,  F.col("points_earned")).otherwise(0)).alias("pts_last_5"),
            F.sum(F.when(F.col("row_num") <= 10, F.col("points_earned")).otherwise(0)).alias("pts_last_10"),
            F.sum(F.when(F.col("row_num") <= 5,  F.col("gf")).otherwise(0)).alias("gf_last_5"),
            F.sum(F.when(F.col("row_num") <= 5,  F.col("ga")).otherwise(0)).alias("ga_last_5"),
            F.sum(F.when((F.col("row_num") <= 5) & (F.col("result") == "W"), 1).otherwise(0)).alias("wins_last_5"),
            F.sum(F.when((F.col("row_num") <= 5) & (F.col("result") == "D"), 1).otherwise(0)).alias("draws_last_5"),
            F.sum(F.when((F.col("row_num") <= 5) & (F.col("result") == "L"), 1).otherwise(0)).alias("losses_last_5"),
        )
    )

    return add_audit_columns(df_form, source="gold/team_form")


# ── 5. Head to Head ───────────────────────────────────────

def build_head_to_head(spark: SparkSession) -> DataFrame:
    """Aggregated H2H record for every team pair."""
    df = (
        read_table(spark, SilverTables.matches)
        .filter(F.col("is_finished") == True)
    )

    df_h2h = (
        df
        .withColumn("team_a_id",
            F.when(F.col("home_team_id") < F.col("away_team_id"), F.col("home_team_id"))
             .otherwise(F.col("away_team_id"))
        )
        .withColumn("team_b_id",
            F.when(F.col("home_team_id") < F.col("away_team_id"), F.col("away_team_id"))
             .otherwise(F.col("home_team_id"))
        )
        .withColumn("team_a_name",
            F.when(F.col("home_team_id") < F.col("away_team_id"), F.col("home_team_name"))
             .otherwise(F.col("away_team_name"))
        )
        .withColumn("team_b_name",
            F.when(F.col("home_team_id") < F.col("away_team_id"), F.col("away_team_name"))
             .otherwise(F.col("home_team_name"))
        )
        .withColumn("team_a_goals",
            F.when(F.col("home_team_id") < F.col("away_team_id"), F.col("goals_home_ft"))
             .otherwise(F.col("goals_away_ft"))
        )
        .withColumn("team_b_goals",
            F.when(F.col("home_team_id") < F.col("away_team_id"), F.col("goals_away_ft"))
             .otherwise(F.col("goals_home_ft"))
        )
        .groupBy("competition_code", "team_a_id", "team_a_name", "team_b_id", "team_b_name")
        .agg(
            F.count("*").alias("total_meetings"),
            F.sum(F.when(F.col("team_a_goals") > F.col("team_b_goals"), 1).otherwise(0)).alias("team_a_wins"),
            F.sum(F.when(F.col("team_b_goals") > F.col("team_a_goals"), 1).otherwise(0)).alias("team_b_wins"),
            F.sum(F.when(F.col("team_a_goals") == F.col("team_b_goals"), 1).otherwise(0)).alias("draws"),
            F.sum("team_a_goals").alias("team_a_total_goals"),
            F.sum("team_b_goals").alias("team_b_total_goals"),
        )
    )

    return add_audit_columns(df_h2h, source="gold/head_to_head")


# ── Entry point ───────────────────────────────────────────

def run(spark: SparkSession, dbutils=None):
    logger.info("[gold] Starting gold builds")

    steps = [
        ("league_table",  build_league_table,  GoldTables.league_table,  ["competition_code"]),
        ("top_scorers",   build_top_scorers,   GoldTables.top_scorers,   ["competition_code"]),
        ("match_results", build_match_results, GoldTables.match_results, ["competition_code"]),
        ("team_form",     build_team_form,     GoldTables.team_form,     ["competition_code"]),
        ("head_to_head",  build_head_to_head,  GoldTables.head_to_head,  ["competition_code"]),
    ]

    for name, build_fn, table, partitions in steps:
        try:
            logger.info(f"[gold] Building {name}...")
            df = build_fn(spark)
            overwrite_table(df, table, partition_by=partitions or None)
            logger.info(f"[gold] {name} done: {df.count()} rows → {table}")
        except Exception as e:
            logger.error(f"[gold] Failed {name}: {e}", exc_info=True)
            raise

    logger.info("[gold] All gold tables built")
