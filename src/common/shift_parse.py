"""
Silver parsing for NHL shift charts, shared by the nightly batch
(src/batch/batch_silver_shifts.py) and the live pipeline
(src/live/live_pipeline.py), so a shift chart becomes silver rows through the
same code whichever path it arrives on.

Source: https://api.nhle.com/stats/rest/en/shiftcharts?cayenneExp=gameId=<id>
(the NHL stats API, a different host from api-web.nhle.com). It returns
{"data": [...], "total": n}, one entry per shift, plus a few goal markers:

  typeCode 517  a shift: playerId, teamId, period, shiftNumber,
                startTime / endTime / duration as "MM:SS" within the period
  typeCode 505  a goal marker (eventNumber = the play's eventId). Redundant
                with the play-by-play goal event, so it stays in bronze only.

Shift data only exists from the 2010-11 season on; older games return an
empty list.

  nhl.silver.game_shifts   one row per (game_id, player_id, shift_number)

Pure Python — no Spark session needed at import time.
"""

import re
from datetime import datetime
from pyspark.sql.types import (
    StructType, StructField,
    LongType, IntegerType, StringType, TimestampType,
)

SHIFTS_TABLE = "nhl.silver.game_shifts"

SHIFT_TYPE_CODE = 517   # a player's shift; 505 = goal marker (not loaded)

# Same game types as the play-by-play silver tables (see silver_parse.py):
# 1 = preseason, 2 = regular season, 3 = playoffs.
SILVER_GAME_TYPES = {1, 2, 3}

_GAME_ID_IN_URL = re.compile(r"gameId=(\d+)")


def game_id_from_source(source: str):
    """The game id in a shift-chart URL, or None."""
    m = _GAME_ID_IN_URL.search(source or "")
    return int(m.group(1)) if m else None


def game_type_from_id(game_id: int) -> int:
    """Game ids are YYYYTTNNNN: season start year, game type, game number."""
    return (game_id // 10000) % 100


def is_silver_game_id(game_id: int) -> bool:
    return game_type_from_id(game_id) in SILVER_GAME_TYPES


def clock_to_seconds(v):
    """'MM:SS' → seconds, or None if missing or malformed."""
    if not v or not isinstance(v, str) or ":" not in v:
        return None
    try:
        m, s = v.split(":", 1)
        return int(m) * 60 + int(s)
    except ValueError:
        return None


def _int(v):
    return int(v) if v is not None else None


def _str(v):
    return str(v) if v is not None else None


# Player and team names are not kept: they're in silver.game_rosters and
# silver.games. Times are kept both as the API's "MM:SS" and as seconds into
# the period, which is what the on-ice join uses.
SHIFTS_SCHEMA = StructType([
    StructField("game_id",             LongType()),
    StructField("player_id",           LongType()),
    StructField("shift_number",        IntegerType()),   # 1, 2, 3 … per player per game
    StructField("shift_id",            LongType()),      # the API's own id for the shift
    StructField("team_id",             IntegerType()),
    StructField("period_number",       IntegerType()),
    StructField("start_time",          StringType()),    # "MM:SS" elapsed in the period
    StructField("end_time",            StringType()),
    StructField("duration",            StringType()),
    StructField("start_seconds",       IntegerType()),   # seconds elapsed in the period
    StructField("end_seconds",         IntegerType()),
    StructField("duration_seconds",    IntegerType()),
    StructField("detail_code",         IntegerType()),
    StructField("source",              StringType()),    # 'batch' (final) or 'live' (game in progress)
    StructField("fetched_at",          TimestampType()), # when the API was called (bronze row)
    StructField("ingestion_timestamp", TimestampType()), # when silver was written
])


def create_shifts_table(spark) -> None:
    """
    Create nhl.silver.game_shifts if it doesn't exist. Both writers call this,
    so whichever runs first makes the table. Clustered on game_id like the
    other silver tables: the per-game replaceWhere (batch and live) and the
    gold on-ice join both filter or join on it.
    """
    cols = ",\n        ".join(
        f"{f.name} {f.dataType.simpleString().upper()}" for f in SHIFTS_SCHEMA.fields
    )
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {SHIFTS_TABLE} (
        {cols}
        ) USING DELTA
        CLUSTER BY (game_id)
    """)


def parse_shifts(game_id: int, entries: list, fetched_at: datetime,
                 source: str, ingestion_ts: datetime) -> list:
    """One SHIFTS_SCHEMA row per shift (typeCode 517) in a shift-chart response."""
    rows = {}
    for e in entries or []:
        if _int(e.get("typeCode")) != SHIFT_TYPE_CODE:
            continue
        player_id = _int(e.get("playerId"))
        shift_number = _int(e.get("shiftNumber"))
        if not player_id or shift_number is None:
            continue

        start = clock_to_seconds(e.get("startTime"))
        end = clock_to_seconds(e.get("endTime"))
        duration = clock_to_seconds(e.get("duration"))
        if duration is None and start is not None and end is not None:
            duration = end - start

        # Keyed by the grain, so a duplicated entry can't break it
        rows[(player_id, shift_number)] = {
            "game_id":             game_id,
            "player_id":           player_id,
            "shift_number":        shift_number,
            "shift_id":            _int(e.get("id")),
            "team_id":             _int(e.get("teamId")),
            "period_number":       _int(e.get("period")),
            "start_time":          _str(e.get("startTime")),
            "end_time":            _str(e.get("endTime")),
            "duration":            _str(e.get("duration")),
            "start_seconds":       start,
            "end_seconds":         end,
            "duration_seconds":    duration,
            "detail_code":         _int(e.get("detailCode")),
            "source":              source,
            "fetched_at":          fetched_at,
            "ingestion_timestamp": ingestion_ts,
        }
    return list(rows.values())
