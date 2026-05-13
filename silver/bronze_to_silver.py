# ============================================================
# silver/bronze_to_silver.py
#
# LAYER: Catalog Bronze  →  Catalog Silver
#
# Reads from football_bronze.* tables, transforms,
# and upserts into football_silver.* tables.
# ============================================================

import logging
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    IntegerType, LongType, StringType,
    DoubleType, TimestampType, DateType, BooleanType,
)

from config.catalog import BronzeTables, SilverTables
from utils.helpers import (
    upsert_table, add_audit_columns,
    read_table, setup_logging,
)

logger = setup_logging("silver")


# ── Matches ───────────────────────────────────────────────

def transform_matches(spark: SparkSession) -> DataFrame:
    """
    Flatten bronze matches into clean, typed Silver rows.
    Reads from: football_bronze.matches
    """
    df_raw = read_table(spark, BronzeTables.matches)

    df = (
        df_raw
        .select(
            # ── Core ───────────────────────────────────
            F.col("id").cast(LongType()).alias("match_id"),
            F.col("utcDate").cast(TimestampType()).alias("match_utc_datetime"),
            F.to_date(F.col("utcDate")).alias("match_date"),
            F.col("status").cast(StringType()).alias("status"),
            F.col("matchday").cast(IntegerType()).alias("matchday"),
            F.col("stage").cast(StringType()).alias("stage"),
            F.col("group").cast(StringType()).alias("group_name"),

            # ── Competition ────────────────────────────
            F.col("competition.id").cast(IntegerType()).alias("competition_id"),
            F.col("competition.name").cast(StringType()).alias("competition_name"),
            F.col("_competition_code").alias("competition_code"),

            # ── Season ─────────────────────────────────
            F.col("season.id").cast(IntegerType()).alias("season_id"),
            F.col("season.startDate").cast(DateType()).alias("season_start"),
            F.col("season.endDate").cast(DateType()).alias("season_end"),
            F.col("season.currentMatchday").cast(IntegerType()).alias("season_current_matchday"),

            # ── Home team ──────────────────────────────
            F.col("homeTeam.id").cast(IntegerType()).alias("home_team_id"),
            F.col("homeTeam.name").cast(StringType()).alias("home_team_name"),
            F.col("homeTeam.shortName").cast(StringType()).alias("home_team_short"),
            F.col("homeTeam.tla").cast(StringType()).alias("home_team_tla"),

            # ── Away team ──────────────────────────────
            F.col("awayTeam.id").cast(IntegerType()).alias("away_team_id"),
            F.col("awayTeam.name").cast(StringType()).alias("away_team_name"),
            F.col("awayTeam.shortName").cast(StringType()).alias("away_team_short"),
            F.col("awayTeam.tla").cast(StringType()).alias("away_team_tla"),

            # ── Score ──────────────────────────────────
            F.col("score.winner").cast(StringType()).alias("winner"),
            F.col("score.fullTime.home").cast(IntegerType()).alias("goals_home_ft"),
            F.col("score.fullTime.away").cast(IntegerType()).alias("goals_away_ft"),
            F.col("score.halfTime.home").cast(IntegerType()).alias("goals_home_ht"),
            F.col("score.halfTime.away").cast(IntegerType()).alias("goals_away_ht"),

            # ── Referee ────────────────────────────────
            F.col("referees")[0]["name"].cast(StringType()).alias("referee_name"),

            F.col("_run_date"),
            F.col("_ingested_at"),
        )

        # ── Derived columns ────────────────────────────
        .withColumn("total_goals",
            F.when(F.col("goals_home_ft").isNotNull(),
                F.col("goals_home_ft") + F.col("goals_away_ft")
            ).otherwise(F.lit(None).cast(IntegerType()))
        )
        .withColumn("goal_diff_home",
            F.when(F.col("goals_home_ft").isNotNull(),
                F.col("goals_home_ft") - F.col("goals_away_ft")
            ).otherwise(F.lit(None).cast(IntegerType()))
        )
        .withColumn("result_label",
            F.when(F.col("winner") == "HOME_TEAM", F.lit("H"))
            .when(F.col("winner") == "AWAY_TEAM", F.lit("A"))
            .when(F.col("winner") == "DRAW",      F.lit("D"))
            .otherwise(F.lit(None))
        )
        .withColumn("is_finished",
            F.col("status").isin(["FINISHED"]).cast(BooleanType())
        )

        .dropDuplicates(["match_id"])
    )

    return add_audit_columns(df, source="silver/matches")


# ── Standings ─────────────────────────────────────────────

def transform_standings(spark: SparkSession) -> DataFrame:
    df_raw = read_table(spark, BronzeTables.standings)

    df = (
        df_raw
        .select(
            F.col("_competition_code").alias("competition_code"),
            F.col("_competition_name").alias("competition_name"),
            F.col("_stage").alias("stage"),
            F.col("_type").alias("table_type"),
            F.col("_run_date"),

            F.col("position").cast(IntegerType()).alias("position"),
            F.col("team.id").cast(IntegerType()).alias("team_id"),
            F.col("team.name").cast(StringType()).alias("team_name"),
            F.col("team.shortName").cast(StringType()).alias("team_short"),
            F.col("team.tla").cast(StringType()).alias("team_tla"),

            F.col("playedGames").cast(IntegerType()).alias("played"),
            F.col("won").cast(IntegerType()).alias("won"),
            F.col("draw").cast(IntegerType()).alias("drawn"),
            F.col("lost").cast(IntegerType()).alias("lost"),
            F.col("points").cast(IntegerType()).alias("points"),
            F.col("goalsFor").cast(IntegerType()).alias("goals_for"),
            F.col("goalsAgainst").cast(IntegerType()).alias("goals_against"),
            F.col("goalDifference").cast(IntegerType()).alias("goal_difference"),
            F.col("form").cast(StringType()).alias("last_5_form"),
        )
        .withColumn("points_per_game",
            F.round(F.col("points") / F.col("played"), 2)
        )
        .withColumn("win_pct",
            F.round(F.col("won") / F.col("played") * 100, 1)
        )
        .withColumn("goals_per_game",
            F.round(F.col("goals_for") / F.col("played"), 2)
        )
        .dropDuplicates(["competition_code", "team_id", "_run_date", "table_type"])
    )

    return add_audit_columns(df, source="silver/standings")


# ── Scorers ───────────────────────────────────────────────

def transform_scorers(spark: SparkSession) -> DataFrame:
    df_raw = read_table(spark, BronzeTables.scorers)

    df = (
        df_raw
        .select(
            F.col("_competition_code").alias("competition_code"),
            F.col("_competition_name").alias("competition_name"),
            F.col("_run_date"),

            F.col("player.id").cast(IntegerType()).alias("player_id"),
            F.col("player.name").cast(StringType()).alias("player_name"),
            F.col("player.firstName").cast(StringType()).alias("first_name"),
            F.col("player.lastName").cast(StringType()).alias("last_name"),
            F.col("player.dateOfBirth").cast(DateType()).alias("date_of_birth"),
            F.col("player.nationality").cast(StringType()).alias("nationality"),
            F.col("player.position").cast(StringType()).alias("position"),

            F.col("team.id").cast(IntegerType()).alias("team_id"),
            F.col("team.name").cast(StringType()).alias("team_name"),
            F.col("team.shortName").cast(StringType()).alias("team_short"),

            F.col("goals").cast(IntegerType()).alias("goals"),
            F.col("assists").cast(IntegerType()).alias("assists"),
            F.col("penalties").cast(IntegerType()).alias("penalties"),
        )
        .withColumn("non_penalty_goals",
            F.col("goals") - F.coalesce(F.col("penalties"), F.lit(0))
        )
        .withColumn("goal_contributions",
            F.col("goals") + F.coalesce(F.col("assists"), F.lit(0))
        )
        .withColumn("age",
            F.floor(F.datediff(F.current_date(), F.col("date_of_birth")) / 365.25)
            .cast(IntegerType())
        )
        .dropDuplicates(["player_id", "competition_code", "_run_date"])
    )

    return add_audit_columns(df, source="silver/scorers")


# ── Entry point ───────────────────────────────────────────

def run(spark: SparkSession, dbutils=None, run_date: str = None):
    from utils.api_client import today_str
    run_date = run_date or today_str()

    logger.info(f"[silver] Starting silver transforms for {run_date}")

    # Matches
    df_matches = transform_matches(spark)
    upsert_table(spark, df_matches, SilverTables.matches,
                 merge_keys=["match_id"],
                 partition_by=["competition_code"])
    logger.info(f"[silver] Matches done: {df_matches.count()} rows")

    # Standings
    df_standings = transform_standings(spark)
    upsert_table(spark, df_standings, SilverTables.standings,
                 merge_keys=["competition_code", "team_id", "_run_date", "table_type"],
                 partition_by=["competition_code"])
    logger.info(f"[silver] Standings done: {df_standings.count()} rows")

    # Scorers
    df_scorers = transform_scorers(spark)
    upsert_table(spark, df_scorers, SilverTables.scorers,
                 merge_keys=["player_id", "competition_code", "_run_date"],
                 partition_by=["competition_code"])
    logger.info(f"[silver] Scorers done: {df_scorers.count()} rows")

    logger.info(f"[silver] Silver complete for {run_date}")
