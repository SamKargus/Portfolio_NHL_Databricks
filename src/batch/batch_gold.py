"""
Gold layer — a Kimball-style star schema over NHL play-by-play data.

Silver is normalised into nhl.silver.games, nhl.silver.game_rosters and
nhl.silver.nhl_plays, written by both the nightly batch and the live pipeline.
Gold is where the dimensional model lives, and it reads silver only.

  * fact_event and dim_game are VIEWs over silver, so games in progress show
    up in gold the moment the live pipeline writes them, alongside the history.
    Silver carries the real NHL player ids for every role, so the fact links to
    players by id — never by name, which would collide on duplicate names
    (e.g. two "Sebastian Aho").
  * The other dimensions are tables rebuilt from silver each run. A player
    making their debut in a live game reaches dim_player on the next run;
    until then their name is in nhl.silver.game_rosters.

Grain & paradigm
----------------
A single atomic fact table at *play* grain, surrounded by conformed dimensions.
Natural business keys (real player_id / team_id / game_id / yyyymmdd date_key)
are used as the join keys — friendlier for ad-hoc SQL than opaque surrogates,
and collision-free.

        dim_date ─┐                 ┌─ dim_team
                  ├──  fact_event  ─┤
        dim_game ─┘                 ├─ dim_player  (role-playing)
   dim_event_type ─────────────────┘

Shifts (2010-11 on) add a second fact at shift grain, plus a bridge that
says who was on the ice for each play:

   fact_event ── bridge_event_on_ice ── fact_shift ── dim_player / dim_team
   (game_id, event_id)   (game_id, event_id, player_id)   (game_id, player_id, shift_number)

Objects produced (tables fully overwritten each run, views replaced — idempotent, safe to re-run):
  nhl.gold.dim_player      one row per player_id (Type 1 — current attributes)
  nhl.gold.dim_player_team player↔team stint history (trades) with valid_from/
                           valid_to/is_current — the slowly-changing part
  nhl.gold.dim_team        one row per team_id
  nhl.gold.dim_game        VIEW over silver.games — one row per game_id
  nhl.gold.dim_date        one row per calendar day, 1917-01-01 to the end of
                           next year (so live games always have a date row)
  nhl.gold.dim_event_type  one row per event type_code
  nhl.gold.fact_event      VIEW over silver — one row per play, real player-id
                           FK per role, plus source/is_final lineage
  nhl.gold.fact_shift      VIEW over silver.game_shifts — one row per shift
  nhl.gold.fact_player_game_toi
                           VIEW — ice time per player per game, from fact_shift
  nhl.gold.bridge_event_on_ice
                           VIEW — one row per (play, player on the ice)

The three shift views are only created once nhl.silver.game_shifts exists
(run batch_bronze_shifts.py and batch_silver_shifts.py first).

All builds are distributed Spark/SQL over silver — no driver-side work.
"""

import logging
from pathlib import Path
from datetime import datetime

from pyspark.sql import functions as F, Window

# ----------------------------------------------------------------------
# Setup (run once)
# ----------------------------------------------------------------------
_cwd = Path.cwd()
LOG_DIR = next((p / "logs" for p in [_cwd, *_cwd.parents] if (p / "logs").is_dir()), _cwd / "logs")
LOG_DIR.mkdir(exist_ok=True)

log_file = LOG_DIR / f"batch_gold_{datetime.now().strftime('%Y%m%d_%H%M%S')}.log"
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[
        logging.FileHandler(log_file),
        logging.StreamHandler(),
    ],
)
logger = logging.getLogger("batch_gold")
logger.info(f"batch_gold started — log: {log_file}")

GAMES_TABLE   = "nhl.silver.games"
ROSTERS_TABLE = "nhl.silver.game_rosters"
PLAYS_TABLE   = "nhl.silver.nhl_plays"
SHIFTS_TABLE  = "nhl.silver.game_shifts"

DIM_PLAYER_TABLE     = "nhl.gold.dim_player"
DIM_PLAYER_TEAM_TABLE = "nhl.gold.dim_player_team"
DIM_TEAM_TABLE       = "nhl.gold.dim_team"
DIM_GAME_TABLE       = "nhl.gold.dim_game"
DIM_DATE_TABLE       = "nhl.gold.dim_date"
DIM_EVENT_TYPE_TABLE = "nhl.gold.dim_event_type"
FACT_EVENT_TABLE     = "nhl.gold.fact_event"
FACT_SHIFT_TABLE     = "nhl.gold.fact_shift"
FACT_PLAYER_GAME_TOI_TABLE = "nhl.gold.fact_player_game_toi"
BRIDGE_EVENT_ON_ICE_TABLE  = "nhl.gold.bridge_event_on_ice"

# Every period is 20 minutes except regular-season overtime (5), which is
# always the last period played, so (period - 1) * 1200 + seconds into the
# period is the game clock for every shift and play.
PERIOD_SECONDS = 1200

# Legacy tables from the previous, non-dimensional gold design — superseded by
# the star schema below and fully reproducible, so we drop them for a clean layer.
LEGACY_TABLES = [
    "nhl.gold.player_stats",
    "nhl.gold.team_stats",
    "nhl.gold.dim_players",
    "nhl.gold.staging_canonical_games",   # staging table from when gold parsed bronze
]

# ----------------------------------------------------------------------
# Silver inputs
# ----------------------------------------------------------------------
def load_roster_spots(spark):
    """One row per (game, player) from silver, with the game's date."""
    return (
        spark.table(ROSTERS_TABLE)
        .join(spark.table(GAMES_TABLE).select("game_id", "game_date"), "game_id")
        .filter(F.col("player_id").isNotNull())
    )


# ----------------------------------------------------------------------
# Dimensions
# ----------------------------------------------------------------------
def build_dim_player(roster_spots):
    """One row per player_id, with the most recently seen descriptive attributes."""
    spots = roster_spots.select(
        "game_date",
        "player_id",
        F.concat_ws(" ", "first_name", "last_name").alias("full_name"),
        "first_name",
        "last_name",
        "position_code",
        "sweater_number",
        "team_id",
        "headshot_url",
    )

    bounds = spots.groupBy("player_id").agg(
        F.min("game_date").alias("first_seen_date"),
        F.max("game_date").alias("last_seen_date"),
    )

    recent = Window.partitionBy("player_id").orderBy(F.col("game_date").desc_nulls_last())
    most_recent = (
        spots
        .withColumn("_rn", F.row_number().over(recent))
        .filter(F.col("_rn") == 1)
        .drop("_rn", "game_date")
    )

    return (
        most_recent
        .join(bounds, "player_id", "left")
        .withColumn("ingestion_timestamp", F.current_timestamp())
        .select(
            "player_id", "full_name", "first_name", "last_name",
            "position_code", "sweater_number", "team_id", "headshot_url",
            "first_seen_date", "last_seen_date", "ingestion_timestamp",
        )
    )


def build_dim_player_team(roster_spots):
    """
    Player↔team stint history (the slowly-changing part of a player's identity).
    One row per contiguous spell a player spent on a team, derived from per-game
    rosters. Captures trades — including mid-season moves and a player
    returning to a former team (each spell is its own stint).

    Grain: (player_id, team_id, valid_from). Columns:
      player_id, team_id, valid_from, valid_to, games_in_stint, is_current
    """
    spots = (
        roster_spots
        .select("game_date", "player_id", "team_id")
        .filter(F.col("team_id").isNotNull() & F.col("game_date").isNotNull())
    )

    # Collapse to one team per player per game (guards against any duplicate spots).
    one_per_game = Window.partitionBy("player_id", "game_date").orderBy(F.col("team_id"))
    per_game = (
        spots
        .withColumn("_rn", F.row_number().over(one_per_game))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )

    # Gaps-and-islands: a new stint begins whenever the team differs from the
    # team in the player's previous game (chronologically).
    order = Window.partitionBy("player_id").orderBy("game_date")
    flagged = (
        per_game
        .withColumn("prev_team", F.lag("team_id").over(order))
        .withColumn(
            "is_new_stint",
            (F.col("prev_team").isNull() | (F.col("prev_team") != F.col("team_id"))).cast("int"),
        )
        .withColumn("stint_id", F.sum("is_new_stint").over(order))  # running island id
    )

    stints = (
        flagged
        .groupBy("player_id", "stint_id", "team_id")
        .agg(
            F.min("game_date").alias("valid_from"),
            F.max("game_date").alias("valid_to"),
            F.count("*").alias("games_in_stint"),
        )
    )

    # The player's most recent stint is the current one.
    current = Window.partitionBy("player_id").orderBy(F.col("valid_from").desc())
    return (
        stints
        .withColumn("_rn", F.row_number().over(current))
        .withColumn("is_current", F.col("_rn") == 1)
        .drop("_rn", "stint_id")
        .withColumn("ingestion_timestamp", F.current_timestamp())
        .select(
            "player_id", "team_id", "valid_from", "valid_to",
            "games_in_stint", "is_current", "ingestion_timestamp",
        )
    )


def build_dim_team(games):
    """One row per team_id, most recent descriptive attributes across home/away."""
    def _side(side):
        return games.select(
            F.col("game_date"),
            F.col(f"{side}_team_id").alias("team_id"),
            F.col(f"{side}_team_abbrev").alias("abbrev"),
            F.col(f"{side}_team_name").alias("team_name"),
            F.col(f"{side}_team_place_name").alias("place_name"),
            F.col(f"{side}_team_logo").alias("logo_url"),
            F.col(f"{side}_team_dark_logo").alias("dark_logo_url"),
        )

    teams = _side("home").union(_side("away")).filter(F.col("team_id").isNotNull())

    recent = Window.partitionBy("team_id").orderBy(F.col("game_date").desc_nulls_last())
    return (
        teams
        .withColumn("_rn", F.row_number().over(recent))
        .filter(F.col("_rn") == 1)
        .drop("_rn", "game_date")
        .withColumn("ingestion_timestamp", F.current_timestamp())
        .select(
            "team_id", "abbrev", "team_name", "place_name",
            "logo_url", "dark_logo_url", "ingestion_timestamp",
        )
    )


def create_view(spark, name: str, comment: str, select_sql: str) -> None:
    """CREATE OR REPLACE VIEW, dropping a table of the same name first."""
    # Several gold objects used to be tables, and a view can't replace a table in place.
    schema, table = name.split(".")[1:]
    existing = spark.sql(f"""
        SELECT table_type FROM nhl.information_schema.tables
        WHERE table_schema = '{schema}' AND table_name = '{table}'
    """).collect()
    if existing and existing[0].table_type != "VIEW":
        spark.sql(f"DROP TABLE {name}")
        logger.info(f"Dropped old {name} table (replaced by a view over silver)")
    spark.sql(f"CREATE OR REPLACE VIEW {name} COMMENT '{comment}' AS {select_sql}")
    logger.info(f"Created view: {name}")


def create_dim_game_view(spark):
    """One row per game_id holding all game-level context — live games included."""
    create_view(spark, DIM_GAME_TABLE, f"One row per game — batch history + live games, over {GAMES_TABLE}", f"""
        SELECT
            game_id,
            season,
            game_type,
            game_date,
            CAST(date_format(game_date, 'yyyyMMdd') AS INT) AS date_key,
            start_time_utc,
            venue,
            venue_location,
            game_state,
            game_schedule_state,
            limited_scoring,
            reg_periods,
            last_period_type,
            home_team_id,
            away_team_id,
            home_final_score,
            away_final_score,
            home_final_sog,
            away_final_sog,
            source,
            is_final,
            ingestion_timestamp
        FROM {GAMES_TABLE}
    """)


def build_dim_date(spark):
    """
    Standard calendar dimension: every day from the first NHL season to the end
    of next year. Generated rather than derived from games, so tonight's live
    games still join to a date row before any nightly run has seen them.
    """
    return (
        spark.range(1)
        .select(F.expr(
            "explode(sequence(DATE'1917-01-01', make_date(year(current_date()) + 1, 12, 31), INTERVAL 1 DAY))"
        ).alias("game_date"))
        .withColumn("date_key", F.date_format("game_date", "yyyyMMdd").cast("int"))
        .withColumn("year",         F.year("game_date"))
        .withColumn("month",        F.month("game_date"))
        .withColumn("day",          F.dayofmonth("game_date"))
        .withColumn("quarter",      F.quarter("game_date"))
        .withColumn("week_of_year", F.weekofyear("game_date"))
        .withColumn("day_of_week",  F.dayofweek("game_date"))  # 1=Sun … 7=Sat
        .withColumn("day_name",     F.date_format("game_date", "EEEE"))
        .withColumn("month_name",   F.date_format("game_date", "MMMM"))
        .withColumn("is_weekend",   F.dayofweek("game_date").isin(1, 7))
        .withColumn("ingestion_timestamp", F.current_timestamp())
        .select(
            "date_key", F.col("game_date").alias("full_date"),
            "year", "quarter", "month", "month_name",
            "week_of_year", "day", "day_of_week", "day_name",
            "is_weekend", "ingestion_timestamp",
        )
    )


# ----------------------------------------------------------------------
# Fact view (play grain, over silver) + the event-type dimension derived from it
# ----------------------------------------------------------------------
def create_fact_event_view(spark):
    """
    One row per play, as a view over silver — batch history and live games in
    one place. Player-role columns carry the real NHL player_id and act as
    role-playing foreign keys into dim_player; game_id → dim_game,
    date_key → dim_date, type_code → dim_event_type, event_owner_team_id →
    dim_team. (game_id, event_id) is the natural grain.

    Lineage: source = 'batch' (final, from bronze) or 'live' (game in progress);
    is_final says whether the game was over when the row was written.
    """
    create_view(spark, FACT_EVENT_TABLE, "One row per play (game_id, event_id) — batch history + live games, over silver", f"""
        SELECT
            -- foreign keys
            p.game_id,
            CAST(date_format(g.game_date, 'yyyyMMdd') AS INT) AS date_key,
            type_code,
            event_owner_team_id,
            -- player-role foreign keys (→ dim_player)
            scoring_player_id,
            assist1_player_id,
            assist2_player_id,
            assist3_player_id,
            shooting_player_id,
            goalie_in_net_id,
            hitting_player_id,
            hittee_player_id,
            blocking_player_id,
            winning_player_id,
            losing_player_id,
            committed_by_player_id,
            drawn_by_player_id,
            served_by_player_id,
            p.player_id,
            -- degenerate dimensions / play descriptors
            event_id,
            sort_order,
            type_desc_key,
            period_number,
            period_type,
            time_in_period,
            time_remaining,
            situation_code,
            home_team_defending_side,
            x_coord,
            y_coord,
            zone_code,
            shot_type,
            -- measures
            scoring_player_total,
            assist1_player_total,
            assist2_player_total,
            assist3_player_total,
            away_score,
            home_score,
            away_sog,
            home_sog,
            penalty_type_code,
            penalty_desc_key,
            penalty_duration,
            stoppage_reason,
            secondary_stoppage_reason,
            -- lineage
            p.source,
            g.is_final,
            g.fetched_at,
            p.ingestion_timestamp
        FROM {PLAYS_TABLE} p
        JOIN {GAMES_TABLE} g ON g.game_id = p.game_id
        WHERE p.event_id IS NOT NULL
    """)


def build_dim_event_type(fact_event):
    """One row per event type_code, derived from the fact table."""
    recent = Window.partitionBy("type_code").orderBy(F.col("type_desc_key").asc_nulls_last())
    return (
        fact_event
        .select("type_code", "type_desc_key")
        .filter(F.col("type_code").isNotNull())
        .withColumn("_rn", F.row_number().over(recent))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
        .withColumn("ingestion_timestamp", F.current_timestamp())
        .select("type_code", "type_desc_key", "ingestion_timestamp")
    )


# ----------------------------------------------------------------------
# Shifts: fact_shift, ice time per game, and the play ↔ on-ice bridge
# ----------------------------------------------------------------------
def create_fact_shift_view(spark):
    """
    One row per shift (game_id, player_id, shift_number). player_id → dim_player,
    team_id → dim_team, game_id → dim_game, date_key → dim_date.
    Times are seconds into the period (start_seconds, end_seconds) and into
    the game (game_start_seconds, game_end_seconds).
    """
    create_view(spark, FACT_SHIFT_TABLE, f"One row per shift (game_id, player_id, shift_number), over {SHIFTS_TABLE}", f"""
        SELECT
            -- foreign keys
            s.game_id,
            CAST(date_format(g.game_date, 'yyyyMMdd') AS INT) AS date_key,
            s.player_id,
            s.team_id,
            -- shift descriptors
            s.shift_number,
            s.shift_id,
            s.period_number,
            s.start_time,
            s.end_time,
            s.start_seconds,
            s.end_seconds,
            (s.period_number - 1) * {PERIOD_SECONDS} + s.start_seconds AS game_start_seconds,
            (s.period_number - 1) * {PERIOD_SECONDS} + s.end_seconds   AS game_end_seconds,
            -- measures
            s.duration_seconds,
            -- lineage
            s.fetched_at,
            s.ingestion_timestamp
        FROM {SHIFTS_TABLE} s
        JOIN {GAMES_TABLE} g ON g.game_id = s.game_id
    """)


def create_fact_player_game_toi_view(spark):
    """Ice time per player per game (all situations), summed from fact_shift."""
    create_view(spark, FACT_PLAYER_GAME_TOI_TABLE, "Ice time per (game_id, player_id), from fact_shift", f"""
        SELECT
            game_id,
            date_key,
            player_id,
            team_id,
            COUNT(*)                                     AS shift_count,
            SUM(duration_seconds)                        AS toi_seconds,
            format_string('%d:%02d', SUM(duration_seconds) DIV 60,
                                     SUM(duration_seconds) % 60) AS toi,
            ROUND(AVG(duration_seconds), 1)              AS avg_shift_seconds,
            MAX(duration_seconds)                        AS longest_shift_seconds
        FROM {FACT_SHIFT_TABLE}
        GROUP BY game_id, date_key, player_id, team_id
    """)


def create_bridge_event_on_ice_view(spark):
    """
    One row per (game_id, event_id, player_id): every player on the ice for a
    play, goalies included. Join it to fact_event on (game_id, event_id) and
    to fact_shift on (game_id, player_id, shift_number).

    The NHL clock has whole seconds, so a play at the exact second of a line
    change matches both the shift ending and the shift starting. The rule:
      * faceoff — the players starting their shift take the draw:
            start_seconds <= t < end_seconds
      * any other play (shot, goal, hit, penalty, stoppage…) — it happened
        before the change, so the players finishing their shift were on:
            start_seconds < t <= end_seconds
    Checked against situationCode skater counts on sample games from 2010-11
    to 2023-24: 95–99% of plays match. The rest are mostly at penalties and
    line changes, where the situation code itself lags. Shootout plays have
    no shifts, so they have no rows here.
    """
    create_view(spark, BRIDGE_EVENT_ON_ICE_TABLE, "Players on the ice for each play (game_id, event_id, player_id)", f"""
        WITH plays AS (
            SELECT
                game_id,
                event_id,
                period_number,
                type_desc_key,
                event_owner_team_id,
                CAST(split_part(time_in_period, ':', 1) AS INT) * 60
                  + CAST(split_part(time_in_period, ':', 2) AS INT) AS event_seconds
            FROM {PLAYS_TABLE}
            WHERE event_id IS NOT NULL
              AND time_in_period IS NOT NULL
              AND coalesce(period_type, '') <> 'SO'
        )
        SELECT
            -- keys
            p.game_id,
            p.event_id,
            s.player_id,
            s.team_id,
            s.shift_number,
            -- when
            p.period_number,
            p.event_seconds,
            (p.period_number - 1) * {PERIOD_SECONDS} + p.event_seconds AS game_seconds,
            -- for / against: was the player on the team that made the play?
            s.team_id = p.event_owner_team_id AS is_event_owner_team
        FROM plays p
        JOIN {SHIFTS_TABLE} s
          ON  s.game_id       = p.game_id
          AND s.period_number = p.period_number
          AND CASE WHEN p.type_desc_key = 'faceoff'
                   THEN p.event_seconds >= s.start_seconds AND p.event_seconds <  s.end_seconds
                   ELSE p.event_seconds >  s.start_seconds AND p.event_seconds <= s.end_seconds
              END
    """)


# ----------------------------------------------------------------------
# Write helper
# ----------------------------------------------------------------------
def overwrite_table(df, table):
    (
        df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(table)
    )
    logger.info(f"Written: {table}")


# ----------------------------------------------------------------------
# Main
# ----------------------------------------------------------------------
spark.sql("CREATE SCHEMA IF NOT EXISTS nhl.gold")
logger.info("Gold schema ready.")

for legacy in LEGACY_TABLES:
    spark.sql(f"DROP TABLE IF EXISTS {legacy}")
    logger.info(f"Dropped legacy table (superseded by star schema): {legacy}")

roster_spots = load_roster_spots(spark)
games = spark.table(GAMES_TABLE)

logger.info("Building dim_player…")
overwrite_table(build_dim_player(roster_spots), DIM_PLAYER_TABLE)

logger.info("Building dim_player_team…")
overwrite_table(build_dim_player_team(roster_spots), DIM_PLAYER_TEAM_TABLE)

logger.info("Building dim_team…")
overwrite_table(build_dim_team(games), DIM_TEAM_TABLE)

logger.info("Creating dim_game view over silver…")
create_dim_game_view(spark)

logger.info("Building dim_date…")
overwrite_table(build_dim_date(spark), DIM_DATE_TABLE)

logger.info("Creating fact_event view over silver…")
create_fact_event_view(spark)
fact_event = spark.table(FACT_EVENT_TABLE)

logger.info("Building dim_event_type…")
overwrite_table(build_dim_event_type(fact_event), DIM_EVENT_TYPE_TABLE)

if spark.catalog.tableExists(SHIFTS_TABLE):
    logger.info("Creating shift views over silver…")
    create_fact_shift_view(spark)
    create_fact_player_game_toi_view(spark)
    create_bridge_event_on_ice_view(spark)
else:
    logger.warning(f"{SHIFTS_TABLE} doesn't exist yet — skipping fact_shift, "
                   f"fact_player_game_toi and bridge_event_on_ice. "
                   f"Run batch_bronze_shifts.py and batch_silver_shifts.py first.")

logger.info("batch_gold complete.")
