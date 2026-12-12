"""
Silver shifts: parse nhl.bronze.nhl_shifts into nhl.silver.game_shifts, one
row per (game_id, player_id, shift_number).

Works like batch_silver.py: a tracker table records which bronze rows have
been handled, bronze rows are read newest first so a re-loaded game's latest
row wins, and each chunk replaces its games' rows with replaceWhere, so
re-running is always safe. Only game types 1/2/3 are loaded, matching the
play-by-play silver tables.
"""

import json
import logging
import sys
import time
from pathlib import Path
from datetime import datetime
from pyspark.sql.types import StructType, StructField, LongType, IntegerType, TimestampType

# Shared parsing lives in src/common
_cwd = Path.cwd()
sys.path.insert(0, str(next(
    (p / "src" / "common" for p in [_cwd, *_cwd.parents] if (p / "src" / "common").is_dir()),
    _cwd,
)))
from shift_parse import (  # noqa: E402
    SHIFTS_TABLE, SHIFTS_SCHEMA, SHIFT_TYPE_CODE,
    parse_shifts, game_id_from_source, is_silver_game_id,
)

# ----------------------------------------------------------------------
# Setup (run once)
# ----------------------------------------------------------------------
LOG_DIR = next((p / "logs" for p in [_cwd, *_cwd.parents] if (p / "logs").is_dir()), _cwd / "logs")
LOG_DIR.mkdir(exist_ok=True)

log_file = LOG_DIR / f"batch_silver_shifts_{datetime.now().strftime('%Y%m%d_%H%M%S')}.log"
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[
        logging.FileHandler(log_file),
        logging.StreamHandler(),
    ],
)
logger = logging.getLogger("batch_silver_shifts")
logger.info(f"batch_silver_shifts started — log: {log_file}")

BRONZE_TABLE = "nhl.bronze.nhl_shifts"

# One row per bronze row this script has handled. Drop it together with
# game_shifts when rebuilding.
PROCESSED_TABLE = "nhl.silver.processed_shifts"

CHUNK_SIZE = 500          # flush silver rows to Delta every N games
BRONZE_BATCH_SIZE = 200   # raw JSON rows fetched from bronze per batch (~100 KB each)
MAX_FLUSH_RETRIES = 5
FLUSH_RETRY_BASE_DELAY = 30  # seconds; doubles each attempt

RUN_TIMESTAMP = datetime.now()

# ----------------------------------------------------------------------
# Field contract — a missing required field halts the run (API change);
# an unknown field only warns (data in bronze not yet captured in silver).
# ----------------------------------------------------------------------
REQUIRED_RESPONSE_FIELDS = {"data"}
REQUIRED_SHIFT_FIELDS = {
    "gameId", "playerId", "teamId", "period", "shiftNumber",
    "startTime", "endTime", "typeCode",
}
KNOWN_SHIFT_FIELDS = REQUIRED_SHIFT_FIELDS | {
    "id", "detailCode", "duration", "eventDescription", "eventDetails",
    "eventNumber", "firstName", "lastName", "hexValue", "teamAbbrev", "teamName",
}

_seen_warnings: set = set()


def validate_response(game_id: int, data: dict) -> None:
    errors = [f"response field '{f}' is missing" for f in sorted(REQUIRED_RESPONSE_FIELDS - data.keys())]
    unknown: set = set()
    for e in data.get("data") or []:
        unknown |= e.keys() - KNOWN_SHIFT_FIELDS
        if e.get("typeCode") == SHIFT_TYPE_CODE:
            for f in sorted(REQUIRED_SHIFT_FIELDS - e.keys()):
                errors.append(f"required shift field '{f}' missing (id={e.get('id', '?')})")

    for f in sorted(unknown):
        if f not in _seen_warnings:
            logger.warning(
                f"NEW UNMAPPED FIELD — shift chart: '{f}' (game_id={game_id}). "
                f"Add to KNOWN_SHIFT_FIELDS and the silver schema to capture it."
            )
            _seen_warnings.add(f)

    if errors:
        msg = (
            f"PIPELINE STOPPED — game_id={game_id} shift chart is missing required fields: "
            + ", ".join(errors[:10])
            + ". A previously mapped API field may have been renamed or removed."
        )
        logger.error(msg)
        raise ValueError(msg)

# ----------------------------------------------------------------------
# Ensure silver tables exist
# ----------------------------------------------------------------------
spark.sql("CREATE SCHEMA IF NOT EXISTS nhl.silver")


def _ddl(schema: StructType) -> str:
    return ",\n        ".join(f"{f.name} {f.dataType.simpleString().upper()}" for f in schema.fields)


# Clustered on game_id like the other silver tables: the per-game replaceWhere
# and the gold on-ice join both filter or join on it.
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {SHIFTS_TABLE} (
        {_ddl(SHIFTS_SCHEMA)}
    ) USING DELTA
    CLUSTER BY (game_id)
""")

PROCESSED_SCHEMA = StructType([
    StructField("bronze_event_id", LongType()),
    StructField("game_id",         LongType()),
    StructField("shift_count",     IntegerType()),   # NULL = not loaded: duplicate bronze row or excluded game type
    StructField("processed_at",    TimestampType()),
])

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {PROCESSED_TABLE} (
        bronze_event_id BIGINT,
        game_id         BIGINT,
        shift_count     INT,
        processed_at    TIMESTAMP
    ) USING DELTA
""")

logger.info("Silver shift tables ready.")

# ----------------------------------------------------------------------
# Writes
# ----------------------------------------------------------------------
def _with_retries(write, what: str) -> None:
    for attempt in range(1, MAX_FLUSH_RETRIES + 1):
        try:
            write()
            return
        except Exception as e:
            if attempt == MAX_FLUSH_RETRIES:
                raise
            delay = FLUSH_RETRY_BASE_DELAY * (2 ** (attempt - 1))
            logger.warning(
                f"{what} attempt {attempt}/{MAX_FLUSH_RETRIES} failed "
                f"({type(e).__name__}), retrying in {delay}s..."
            )
            time.sleep(delay)


def _flush(game_ids: list, shifts: list, tracking: list) -> None:
    # replaceWhere swaps out every existing row for these games in one atomic
    # commit, so a retry or a re-run never duplicates shifts. A game whose
    # response was empty is in game_ids too, which clears any old rows for it.
    if game_ids:
        predicate = f"game_id IN ({','.join(str(g) for g in game_ids)})"
        _with_retries(
            lambda: spark.createDataFrame(shifts, schema=SHIFTS_SCHEMA)
                .write.format("delta").mode("overwrite")
                .option("replaceWhere", predicate)
                .saveAsTable(SHIFTS_TABLE),
            f"Write to {SHIFTS_TABLE}",
        )
    # Recorded only after silver is written: if the run dies in between, the
    # chunk is simply re-processed next run.
    _with_retries(
        lambda: spark.createDataFrame(tracking, schema=PROCESSED_SCHEMA)
            .write.format("delta").mode("append")
            .saveAsTable(PROCESSED_TABLE),
        "Tracking write",
    )

# ----------------------------------------------------------------------
# Main execution
# ----------------------------------------------------------------------
if __name__ == "__main__":
    # If game_shifts was dropped or emptied but the tracker wasn't, every game
    # would be skipped and silver would stay empty.
    if not spark.sql(f"SELECT 1 FROM {SHIFTS_TABLE} LIMIT 1").collect():
        logger.warning(f"{SHIFTS_TABLE} is empty — clearing {PROCESSED_TABLE} so every game is processed")
        spark.sql(f"TRUNCATE TABLE {PROCESSED_TABLE}")

    pending_event_ids = sorted(
        (
            r.event_id
            for r in spark.sql(f"""
                SELECT b.event_id
                FROM {BRONZE_TABLE} b
                LEFT ANTI JOIN {PROCESSED_TABLE} p ON b.event_id = p.bronze_event_id
            """).collect()
        ),
        reverse=True,
    )
    logger.info(f"Bronze rows not yet processed: {len(pending_event_ids)}")

    chunk_game_ids, chunk_shifts, chunk_tracking = [], [], []
    seen_game_ids = set()
    processed = skipped = excluded = empty = errors = 0

    for batch_start in range(0, len(pending_event_ids), BRONZE_BATCH_SIZE):
        batch_ids = pending_event_ids[batch_start:batch_start + BRONZE_BATCH_SIZE]
        ids_csv = ",".join(str(eid) for eid in batch_ids)

        batch_rows = spark.sql(
            f"SELECT event_id, ingestion_timestamp, source, raw_json "
            f"FROM {BRONZE_TABLE} WHERE event_id IN ({ids_csv})"
        ).collect()

        for row in sorted(batch_rows, key=lambda r: r.event_id, reverse=True):
            try:
                game_id = game_id_from_source(row.source)
                if not game_id:
                    logger.error(f"No game id in source '{row.source}' (event_id={row.event_id})")
                    errors += 1
                    continue

                if game_id in seen_game_ids:
                    # Older duplicate bronze row for a game handled this run
                    chunk_tracking.append((row.event_id, game_id, None, RUN_TIMESTAMP))
                    skipped += 1
                    continue
                seen_game_ids.add(game_id)

                if not is_silver_game_id(game_id):
                    chunk_tracking.append((row.event_id, game_id, None, RUN_TIMESTAMP))
                    excluded += 1
                    continue

                data = json.loads(row.raw_json)
                validate_response(game_id, data)

                shifts = parse_shifts(game_id, data.get("data"), row.ingestion_timestamp,
                                      "batch", RUN_TIMESTAMP)
                if not shifts:
                    empty += 1
                chunk_shifts.extend(shifts)
                chunk_game_ids.append(game_id)
                chunk_tracking.append((row.event_id, game_id, len(shifts), RUN_TIMESTAMP))
                processed += 1

                if processed % CHUNK_SIZE == 0:
                    logger.info(f"Flushing chunk — {processed} games, {len(chunk_shifts)} shift rows...")
                    _flush(chunk_game_ids, chunk_shifts, chunk_tracking)
                    chunk_game_ids, chunk_shifts, chunk_tracking = [], [], []

            except ValueError:
                raise  # missing required field — halt immediately
            except Exception as e:
                logger.error(f"Failed on bronze row (event_id={row.event_id}): {e}")
                errors += 1

    if chunk_tracking:
        logger.info(f"Flushing final chunk — {len(chunk_shifts)} shift rows...")
        _flush(chunk_game_ids, chunk_shifts, chunk_tracking)

    logger.info(f"Done. Processed={processed} (no shift data: {empty}) | Skipped={skipped} | "
                f"Excluded game types={excluded} | Errors={errors}")
