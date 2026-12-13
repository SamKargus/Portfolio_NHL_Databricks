# NHL Play-by-Play Data Pipeline

A batch data engineering pipeline that ingests every NHL play-by-play game from the NHL public API into a Databricks Lakehouse using the **Medallion Architecture** (Bronze → Silver → Gold). The pipeline covers the full history of NHL games from the 1917-18 season to the present day.

---

## Architecture

```
NHL Public API
      │
      ▼
┌─────────────────────────────────────┐
│  BRONZE  nhl.bronze.nhl_events      │  Raw JSON, schema-on-read
│  1 row per game                     │
└─────────────────────────────────────┘
      │
      ▼
┌─────────────────────────────────────┐
│  SILVER  nhl.silver.nhl_plays       │  Parsed, typed, denormalised
│  1 row per play event               │
└─────────────────────────────────────┘
      │
      ▼
┌─────────────────────────────────────┐
│  GOLD  nhl.gold.*                   │  Kimball star schema
│  fact_event + conformed dimensions  │
└─────────────────────────────────────┘
```

All layers are **Delta tables** stored in a Unity Catalog (`nhl`). Gold is built directly from **bronze**, not silver — see [Gold](#gold--batch_goldpy) for why.

---

## Project Structure

```
├── src/
│   └── batch/
│       ├── batch_bronze.py         # Ingests raw play-by-play JSON from the NHL API → bronze
│       ├── batch_bronze_shifts.py  # Ingests raw shift-chart JSON (2010-11 on) → bronze
│       ├── batch_silver.py         # Parses and flattens bronze JSON → silver
│       ├── batch_silver_shifts.py  # Parses shift charts → silver.game_shifts
│       └── batch_gold.py           # Models silver into a star schema → gold
├── SQL/
│   └── initTables/           # DDL notebooks for manual table setup
├── great_expectations/       # Data quality framework (in progress)
├── logs/                     # Timestamped run logs
└── config/                   # Reserved for environment config
```

---

## Pipeline Detail

### Bronze — `batch_bronze.py`

Fetches the complete play-by-play JSON payload from `https://api-web.nhle.com/v1` and writes it verbatim to the bronze Delta table. No parsing, no schema enforcement — raw vault.

**How game IDs are collected**

The NHL schedule endpoint (`/schedule/{date}`) returns a full `gameWeek` (7 days of games) per call. The script steps through the target date range **weekly** rather than daily to avoid fetching each game ID ~7 times.

```
get_all_game_ids(start, end)
  └── get_game_ids_for_day(week_start)   → up to 7 days of game IDs per call
       └── /v1/schedule/{date}
```

Results are deduplicated with `dict.fromkeys()` before any processing begins.

**Idempotency**

Before the processing loop, the script queries `DISTINCT source` from the bronze table and skips any game whose URL is already present.

**Rate limiting**

Requests to the schedule endpoint use exponential backoff (up to 5 retries, `2^attempt` second wait) on HTTP 429 responses.

**Bronze table schema**

| Column | Type | Description |
|--------|------|-------------|
| `event_id` | BIGINT IDENTITY | Surrogate key, auto-generated |
| `ingestion_timestamp` | TIMESTAMP | Time the row was written |
| `source` | STRING | Full API URL used to fetch the game |
| `raw_json` | STRING | Complete JSON response from the API |

---

### Silver — `batch_silver.py`

Reads every unprocessed row from bronze, parses the raw JSON, and writes one flat row per play event to the silver table. Game-level context (venue, teams, final score) is **denormalised onto every play row** so downstream queries never need to join back to a game dimension.

**Field contract validation**

The script maintains explicit sets of known and required fields at every level of the JSON (game, team, play, play details). On each run:

- **New unmapped field detected** → `WARNING` log (fires once per field name per run). The field exists in bronze but is not yet captured in silver.
- **Required mapped field missing** → `ERROR` log + `ValueError` raised. The pipeline halts immediately. This indicates an API breaking change (field renamed or removed).

This means bronze always acts as a full safety net — no data is ever lost, and silver failures are explicit rather than silent nulls.

**Idempotency**

Queries `DISTINCT game_id` from silver on startup and skips any already-processed games.

**Chunked writes**

Rows are accumulated in memory and flushed to Delta every 500 games (`CHUNK_SIZE`) to avoid OOM on large historical backfills.

**Schema evolution**

New columns are added to the live table via `ALTER TABLE` statements that run on every startup and silently no-op if the column already exists. This means re-running the script after adding a new field is always safe.

**Silver table schema**

*One row per play event. 61 columns.*

| Group | Columns |
|-------|---------|
| **Game identity** | `game_id`, `season`, `game_type`, `game_date`, `game_state`, `game_schedule_state`, `limited_scoring`, `special_event` |
| **Venue** | `venue`, `venue_location`, `start_time_utc`, `eastern_utc_offset`, `venue_utc_offset` |
| **Away team** | `away_team_id`, `away_team_abbrev`, `away_team_name`, `away_final_score`, `away_final_sog` |
| **Home team** | `home_team_id`, `home_team_abbrev`, `home_team_name`, `home_final_score`, `home_final_sog` |
| **Game outcome** | `last_period_type`, `reg_periods` |
| **Play identity** | `event_id`, `type_code`, `type_desc_key`, `sort_order`, `situation_code` |
| **Period & time** | `period_number`, `period_type`, `time_in_period`, `time_remaining` |
| **Coordinates** | `x_coord`, `y_coord` |
| **Shot events** | `shot_type`, `shooting_player_id`, `goalie_in_net_id`, `event_owner_team_id` |
| **Goal events** | `scoring_player_id`, `scoring_player_total`, `assist1_player_id`, `assist1_player_total`, `assist2_player_id`, `assist2_player_total`, `assist3_player_id`, `assist3_player_total` |
| **Live score** | `away_score`, `home_score`, `away_sog`, `home_sog` |
| **Hit events** | `hitting_player_id`, `hittee_player_id` |
| **Block events** | `blocking_player_id` |
| **Faceoff events** | `winning_player_id`, `losing_player_id` |
| **Penalty events** | `penalty_type_code`, `penalty_desc_key`, `penalty_duration`, `committed_by_player_id`, `drawn_by_player_id`, `served_by_player_id` |
| **Stoppage events** | `stoppage_reason` |
| **Generic player** | `player_id` (takeaways, giveaways) |
| **Metadata** | `ingestion_timestamp` |

---

### Gold — `batch_gold.py`

A **Kimball star schema** — a single atomic fact table at *play* grain surrounded by conformed dimensions. All tables are fully overwritten each run (idempotent, safe to re-run) and use **natural business keys** (real `player_id` / `team_id` / `game_id` / `yyyymmdd` `date_key`) as join keys, which are friendlier for ad-hoc SQL than opaque surrogates and collision-free.

**Built from bronze, not silver.** Silver is deliberately left un-modelled: it is flat, denormalised, and carries player *names* but no player *ids*. Gold re-parses the bronze JSON (`from_json` + `explode`, fully distributed — no driver-side work) because bronze is the only place that still holds real NHL `player_id`s (in each play's `details` and in `rosterSpots`). Linking facts to players by name would reintroduce the duplicate-name collisions (e.g. two "Sebastian Aho") the id-based model exists to avoid.

```
        dim_date ─┐                 ┌─ dim_team
                  ├──  fact_event  ─┤
        dim_game ─┘                 ├─ dim_player  (role-playing)
   dim_event_type ─────────────────┘
```

| Table | Grain | Notes |
|-------|-------|-------|
| `fact_event` | one row per play `(game_id, event_id)` | Role-playing `player_id` FKs per play role (scorer, assists 1–3, shooter, goalie, hitter, hittee, blocker, faceoff win/lose, penalty committed/drawn/served, generic). `event_owner_team_id` gives team-at-time-of-event. |
| `dim_player` | one row per `player_id` | **Type 1** — current descriptive attributes only. |
| `dim_player_team` | one row per contiguous `(player_id, team_id)` spell | Player↔team **stint history** — the SCD for trades, with `valid_from` / `valid_to` / `is_current` / `games_in_stint`, derived from per-game `rosterSpots` via gaps-and-islands. Kept off `dim_player` so `player_id` stays a clean unique FK on the fact. |
| `dim_team` | one row per `team_id` | Most recent team attributes (abbrev, name, logos). |
| `dim_game` | one row per `game_id` | Game-level context (season, `game_type`, venue, final score/SOG, outcome). |
| `dim_date` | one row per calendar date | Standard calendar dimension keyed by `yyyymmdd` `date_key`. |
| `dim_event_type` | one row per `type_code` | Event-type lookup, derived from the fact. |

Primary consumer is **ad-hoc SQL / notebooks**. Older non-dimensional gold tables (`player_stats`, `team_stats`, `dim_players`) are dropped by this script as superseded.

---

### Shifts and ice time — `batch_bronze_shifts.py` → `batch_silver_shifts.py` → gold

Shift charts say when every player stepped on and off the ice. They come from the NHL **stats** API, a different host from the play-by-play API:

```
https://api.nhle.com/stats/rest/en/shiftcharts?cayenneExp=gameId=<game_id>
```

The data exists from the **2010-11 season** on; older games return an empty list and are never requested.

| Layer | Table | Grain | Notes |
|-------|-------|-------|-------|
| Bronze | `nhl.bronze.nhl_shifts` | one row per game | Raw response, same columns as `nhl_events`. Games are found from the weekly schedule, like play-by-play. An empty response for a game from the last 3 days isn't stored, so the next run asks again (shift charts are published a little after the game). |
| Silver | `nhl.silver.game_shifts` | `(game_id, player_id, shift_number)` | One row per shift: `team_id`, `period_number`, `start_time` / `end_time` / `duration` as `MM:SS`, and the same as `*_seconds` into the period. Names stay in `game_rosters`. The API's goal markers (typeCode 505) stay in bronze only. Tracker: `nhl.silver.processed_shifts`. |
| Gold | `fact_shift` (view) | one row per shift | Adds `date_key` and `game_start_seconds` / `game_end_seconds` (seconds into the game). |
| Gold | `fact_player_game_toi` (view) | `(game_id, player_id)` | Shift count, ice time (`toi_seconds`, `toi` as `M:SS`), average and longest shift. All situations. |
| Gold | `bridge_event_on_ice` (view) | `(game_id, event_id, player_id)` | Every player (goalies included) on the ice for each play, with `team_id` and `is_event_owner_team` (the player's team made the play). |

**Who was on the ice for a play.** Join `fact_event` to `bridge_event_on_ice` on `(game_id, event_id)`:

```sql
SELECT f.event_id, f.period_number, f.time_in_period, f.type_desc_key,
       p.full_name, t.abbrev AS team, b.is_event_owner_team
FROM nhl.gold.fact_event f
JOIN nhl.gold.bridge_event_on_ice b ON b.game_id = f.game_id AND b.event_id = f.event_id
JOIN nhl.gold.dim_player p          ON p.player_id = b.player_id
JOIN nhl.gold.dim_team t            ON t.team_id = b.team_id
WHERE f.game_id = 2023020001 AND f.type_desc_key = 'goal'
ORDER BY f.sort_order, t.abbrev, p.full_name;
```

The bridge matches each play to shifts in the same game and period by time. The clock has whole seconds, so a play at the exact second of a line change touches both the shift ending and the shift starting:

- **faceoff**: the players *starting* their shift take the draw (`start_seconds <= t < end_seconds`)
- **every other play**: it happened before the change, so the players *finishing* their shift were on (`start_seconds < t <= end_seconds`)

Checked against the play-by-play `situationCode` skater counts on sample games from 2010-11 to 2023-24, 95–99% of plays match. Most of the rest are at penalties and line changes, where the situation code itself lags. Shootout plays have no shifts, so they have no rows in the bridge.

**Live games.** The live poller (`src/live/live_poller.py`) also polls each game's shift chart, every 60 seconds and for 20 minutes after the game is final. It writes a snapshot to `/Volumes/nhl/bronze/shifts_live_landing/<game_id>/` whenever the chart changes. The live pipeline (`src/live/live_pipeline.py`) loads these with Auto Loader into `nhl.bronze.nhl_shifts_live_raw`. A sink then replaces the game's `source = 'live'` rows in `nhl.silver.game_shifts` with the newest snapshot, using the same parser as the batch job. The gold shift views read silver, so `fact_shift`, `fact_player_game_toi` and `bridge_event_on_ice` cover games in progress. A shift only appears once the NHL publishes it, so the newest plays can briefly have no on-ice rows. When `batch_silver_shifts` loads the finished game, its rows replace the live ones, and the live sink leaves that game alone from then on.

---

## Setup

### Prerequisites

- Databricks workspace with Unity Catalog enabled
- A catalog named `nhl` (or update the three-part table names in both scripts)
- Python packages: `requests`, `pyspark` (both available in the Databricks runtime)

### Running the pipeline

Run each script as a Databricks notebook or job. `spark` is assumed to be available in the session context.

**Step 1 — Bronze ingestion**

```python
# In batch_bronze.py, each run scans the last LOOKBACK_DAYS:
LOOKBACK_DAYS = 7
END_DATE   = date.today()
START_DATE = END_DATE - timedelta(days=LOOKBACK_DAYS)
```

Then run `batch_bronze.py`. The full history has already been backfilled, so each run only checks the past week for newly finished games, and games already in bronze are skipped. To backfill from scratch (or to catch up after the job hasn't run for more than a week), set `START_DATE = date(1917, 12, 1)` or raise `LOOKBACK_DAYS` for one run. A full backfill takes several hours.

**Step 2 — Silver transformation**

Run `batch_silver.py` after bronze completes. No configuration needed — it automatically detects and processes all bronze rows not yet in silver.

**Step 3 — Gold modelling**

Run `batch_gold.py` after silver completes. No configuration needed — it fully rebuilds the star schema each run.

**Shifts** — run `batch_bronze_shifts.py` then `batch_silver_shifts.py` before `batch_gold.py`. Gold skips the three shift views (with a warning) until `nhl.silver.game_shifts` exists. For the first load, set `START_DATE = date(2010, 9, 1)` in `batch_bronze_shifts.py` for one run (about 20,000 games, a couple of hours); after that, leave the 7-day lookback. The job needs outbound access to `api.nhle.com` as well as `api-web.nhle.com`.

Full nightly order: `batch_bronze` → `batch_bronze_shifts` → `batch_silver` → `batch_silver_shifts` → `batch_gold`.

All three scripts are safe to re-run at any time.

---

## Data Coverage

| Season range | Notes |
|---|---|
| 1917–present | Full history available via the NHL API |
| Pre-~2000 | Some fields absent (e.g. `sog`, coordinates) — stored as `NULL` |
| Pre-~1930 | Up to 3 assists per goal recorded (`assist3_player_id`) |

---

## Logging

Both scripts write timestamped logs to the `logs/` directory and to stdout simultaneously.

```
logs/
├── batch_bronze_20260508_004500.log
└── batch_silver_20260508_004631.log
```

Key log events:

| Level | Meaning |
|-------|---------|
| `INFO` | Normal progress — games found, chunks flushed, run summary |
| `WARNING` | New unmapped API field detected — safe to continue, but schema update recommended |
| `ERROR` | Transient error on a single row (game retried on next run) or pipeline halt |

---

## Tech Stack

| Layer | Technology |
|-------|-----------|
| Compute | Databricks (Spark Connect) |
| Storage | Delta Lake (Unity Catalog) |
| Source API | NHL Public API (`api-web.nhle.com/v1`) |
| Language | Python 3.12 |
| Data quality | Great Expectations (in progress) |
