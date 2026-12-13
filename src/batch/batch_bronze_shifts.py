"""
Bronze shift charts: who was on the ice, and when, for every finished game.

One row per game in nhl.bronze.nhl_shifts, holding the raw response from the
NHL stats API's shift-chart endpoint (a different host from the play-by-play
API):

    https://api.nhle.com/stats/rest/en/shiftcharts?cayenneExp=gameId=<id>

Games are found the same way batch_bronze.py finds them (the weekly schedule),
so the two jobs cover the same games. Shift data only exists from the 2010-11
season on, so earlier games are never requested.

The NHL publishes shift charts a little after the game ends. An empty response
for a game played in the last EMPTY_RETRY_DAYS days isn't stored, so the next
run asks again; after that an empty response is stored like any other, so the
game isn't requested on every run.
"""

import requests
import logging
from pathlib import Path
from datetime import datetime, date, timedelta
import time
import json
from pyspark.sql import Row

# ----------------------------------------------------------------------
# Setup (run once)
# ----------------------------------------------------------------------
_cwd = Path.cwd()
LOG_DIR = next((p / "logs" for p in [_cwd, *_cwd.parents] if (p / "logs").is_dir()), _cwd / "logs")
LOG_DIR.mkdir(exist_ok=True)

log_file = LOG_DIR / f"batch_bronze_shifts_{datetime.now().strftime('%Y%m%d_%H%M%S')}.log"
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[
        logging.FileHandler(log_file),
        logging.StreamHandler(),
    ],
)
logger = logging.getLogger("batch_bronze_shifts")
logger.info(f"batch_bronze_shifts started — log: {log_file}")

SCHEDULE_BASE_URL = "https://api-web.nhle.com/v1"
SHIFTS_URL = "https://api.nhle.com/stats/rest/en/shiftcharts?cayenneExp=gameId={game_id}"

BRONZE_TABLE = "nhl.bronze.nhl_shifts"

# Same rule as batch_bronze: a game is only loaded once it's over.
FINAL_STATES = {"OFF", "FINAL"}

# The API has no shift data before this season (it answers with an empty list).
FIRST_SHIFT_SEASON = 20102011

# Recent games with no shift data yet are asked for again on the next run.
EMPTY_RETRY_DAYS = 3

FLUSH_EVERY = 100
MAX_FLUSH_RETRIES = 5
FLUSH_RETRY_BASE_DELAY = 30  # seconds; doubles each attempt (30, 60, 120, 240)

# Pause after every shift-chart request; a 429 makes it longer for the rest of the run.
REQUEST_PAUSE_S = 0.3
PAUSE_STEP_ON_429_S = 0.2
MAX_REQUEST_PAUSE_S = 3.0
request_pause = REQUEST_PAUSE_S

BRONZE_SCHEMA = "ingestion_timestamp TIMESTAMP, source STRING, raw_json STRING"

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {BRONZE_TABLE} (
        event_id BIGINT GENERATED ALWAYS AS IDENTITY,
        ingestion_timestamp TIMESTAMP,
        source STRING,
        raw_json STRING
    ) USING DELTA
""")
logger.info(f"Table {BRONZE_TABLE} is ready")

# ----------------------------------------------------------------------
# Core functions – fetch one game's shift chart, write games in batches
# ----------------------------------------------------------------------
def fetch_shifts(game_id: str, game_date: date):
    """
    Fetch the shift chart for one game. Returns a Row for the bronze table,
    or None if it couldn't be fetched or is empty but may still be published.
    """
    global request_pause
    url = SHIFTS_URL.format(game_id=game_id)
    logger.info(f"Fetching shifts for game_id={game_id} — {url}")

    for attempt in range(1, 6):
        try:
            response = requests.get(url, timeout=30)
            if response.status_code == 429:
                wait = 2 ** attempt
                request_pause = min(request_pause + PAUSE_STEP_ON_429_S, MAX_REQUEST_PAUSE_S)
                logger.warning(f"429 for game {game_id}, waiting {wait}s (attempt {attempt}); "
                               f"pause between requests now {request_pause:.1f}s")
                time.sleep(wait)
                continue
            if response.status_code != 200:
                logger.error(f"Request failed with status {response.status_code} for game {game_id}")
                return None

            data = response.json()
            shift_count = len(data.get("data") or [])
            if shift_count == 0 and game_date >= date.today() - timedelta(days=EMPTY_RETRY_DAYS):
                logger.info(f"No shift data yet for game {game_id} ({game_date}); will retry next run")
                return None
            if shift_count == 0:
                logger.warning(f"No shift data for game {game_id} ({game_date}); storing the empty response")
            else:
                logger.info(f"Request succeeded — {shift_count} entries")

            return Row(
                ingestion_timestamp=datetime.now(),
                source=url,
                raw_json=json.dumps(data),
            )

        except Exception as e:
            logger.error(f"Exception while fetching shifts for game {game_id}: {e}")
            return None
    logger.error(f"Giving up on game {game_id} after repeated 429s")
    return None


def write_rows(rows: list) -> None:
    """
    Append a batch of games in one commit, retrying on failure. If a commit
    landed but still reported an error, the retry stores those games twice;
    batch_silver_shifts keeps the newest row per game, so that's harmless.
    """
    for attempt in range(1, MAX_FLUSH_RETRIES + 1):
        try:
            spark.createDataFrame(rows, schema=BRONZE_SCHEMA) \
                .write \
                .format("delta") \
                .mode("append") \
                .saveAsTable(BRONZE_TABLE)
            logger.info(f"Inserted {len(rows)} games into {BRONZE_TABLE}")
            return
        except Exception as e:
            if attempt == MAX_FLUSH_RETRIES:
                raise
            delay = FLUSH_RETRY_BASE_DELAY * (2 ** (attempt - 1))
            logger.warning(
                f"Write attempt {attempt}/{MAX_FLUSH_RETRIES} failed "
                f"({type(e).__name__}), retrying in {delay}s..."
            )
            time.sleep(delay)

# ----------------------------------------------------------------------
# Helpers to discover game IDs (same schedule walk as batch_bronze.py)
# ----------------------------------------------------------------------
def get_games_for_week(d: date) -> dict:
    """
    {game_id: game_date} for finished games from FIRST_SHIFT_SEASON on, in
    the gameWeek starting at d.
    """
    url = f"{SCHEDULE_BASE_URL}/schedule/{d.isoformat()}"
    for attempt in range(1, 6):
        try:
            resp = requests.get(url, timeout=15)
            if resp.status_code == 200:
                return {
                    str(game["id"]): date.fromisoformat(gw["date"])
                    for gw in resp.json().get("gameWeek", [])
                    for game in gw.get("games", [])
                    if game.get("gameState") in FINAL_STATES
                    and (game.get("season") or 0) >= FIRST_SHIFT_SEASON
                }
            elif resp.status_code == 429:
                wait = 2 ** attempt
                logger.warning(f"429 for {d}, waiting {wait}s (attempt {attempt})")
                time.sleep(wait)
            else:
                return {}
        except Exception as e:
            logger.warning(f"Error fetching {d}: {e}, waiting before retry")
            time.sleep(2 ** attempt)
    return {}


def get_all_games(start: date, end: date) -> dict:
    """{game_id: game_date} between start and end (inclusive), stepping weekly."""
    games = {}
    current = start
    while current <= end:
        week = get_games_for_week(current)
        games.update(week)
        logger.info(f"Week of {current} → {len(week)} games")
        current += timedelta(weeks=1)
        time.sleep(0.3)
    return games

# ----------------------------------------------------------------------
# Main execution
# ----------------------------------------------------------------------
if __name__ == "__main__":
    # ----- Date range -----
    # Like batch_bronze, each run only scans the last LOOKBACK_DAYS. For the
    # first load (or after the job has missed more than LOOKBACK_DAYS), set
    # START_DATE = date(2010, 9, 1) for one run: that covers every game with
    # shift data. Games already in bronze are skipped.
    LOOKBACK_DAYS = 7
    END_DATE   = date.today()
    START_DATE = END_DATE - timedelta(days=LOOKBACK_DAYS)
    # START_DATE = date(2009,9,1)

    logger.info(f"Collecting game IDs from {START_DATE} to {END_DATE}")
    all_games = get_all_games(START_DATE, END_DATE)
    logger.info(f"Total unique game IDs found: {len(all_games)}")

    # ----- Skip games already in the bronze table -----
    existing_urls = {
        r.source for r in spark.sql(f"SELECT DISTINCT source FROM {BRONZE_TABLE}").collect()
        if r.source
    }
    new_games = [gid for gid in all_games
                 if SHIFTS_URL.format(game_id=gid) not in existing_urls]
    logger.info(f"Already loaded: {len(existing_urls)} | New to process: {len(new_games)}")

    # ----- Process each new game, writing FLUSH_EVERY games per commit -----
    buffer = []
    success_count = 0
    try:
        for idx, gid in enumerate(new_games, 1):
            logger.info(f"Processing {idx}/{len(new_games)}: game {gid}")
            row = fetch_shifts(gid, all_games[gid])
            if row is not None:
                buffer.append(row)
            if len(buffer) >= FLUSH_EVERY:
                write_rows(buffer)
                success_count += len(buffer)
                buffer = []
            time.sleep(request_pause)
    finally:
        if buffer:
            write_rows(buffer)
            success_count += len(buffer)

    logger.info(f"Done. Successfully stored {success_count}/{len(new_games)} new games "
                f"(pause between requests ended at {request_pause:.1f}s).")
