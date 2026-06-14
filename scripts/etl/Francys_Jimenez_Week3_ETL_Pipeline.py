"""
UFC Event Analytics Pipeline
Week 3 Assignment: ETL Pipeline & Data Quality Engineering

Purpose
-------
Extract UFC event data from TheSportsDB API, clean and normalize the records,
create derived analytics fields, run data-quality validations, export finalized
CSV datasets for Power BI, and optionally load the relational tables into a
Supabase PostgreSQL database.

"""

from __future__ import annotations

import json
import logging
import os
import re
import sys
import time
import unicodedata
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Iterable
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

import pandas as pd


# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

UFC_LEAGUE_ID = "4443"
API_KEY = os.getenv("THESPORTSDB_API_KEY", "3")
API_BASE_URL = f"https://www.thesportsdb.com/api/v1/json/{API_KEY}"
START_YEAR = int(os.getenv("UFC_START_YEAR", "2020"))
END_YEAR = int(os.getenv("UFC_END_YEAR", str(date.today().year)))
HTTP_TIMEOUT_SECONDS = 30
MAX_API_ATTEMPTS = 3

DIM_EVENTS_COLUMNS = [
    "event_id",
    "event_name",
    "event_date",
    "event_year",
    "event_month",
    "event_month_name",
    "event_quarter",
    "event_day_of_week",
    "event_type",
    "event_category",
    "country",
    "city",
    "venue",
    "event_location",
    "media_available",
    "record_quality_score",
    "record_quality_status",
]

DIM_FIGHTERS_COLUMNS = [
    "fighter",
    "fighter_key",
    "fighter_display_name",
]

FACT_APPEARANCES_COLUMNS = [
    "appearance_id",
    "event_id",
    "fighter",
    "event_name",
    "event_date",
    "event_year",
    "event_type",
    "event_category",
    "country",
    "venue",
    "fighter_position",
]

FIGHTER_STATS_COLUMNS = [
    "fighter",
    "fighter_full_name",
    "ufcstats_url",
    "record",
    "height",
    "weight",
    "reach",
    "stance",
    "dob",
    "slpm",
    "str_acc",
    "sapm",
    "str_def",
    "td_avg",
    "td_acc",
    "td_def",
    "sub_avg",
    "pull_status",
]

EVENT_MEDIA_SOURCE_COLUMNS = [
    "strPoster",
    "strSquare",
    "strFanart",
    "strThumb",
    "strBanner",
    "strVideo",
]

QUALITY_FIELDS = [
    "event_id",
    "event_name",
    "event_date",
    "fighter_1",
    "fighter_2",
    "country",
    "venue",
]


# ---------------------------------------------------------------------------
# Paths and logging
# ---------------------------------------------------------------------------


def locate_project_dir() -> Path:
    """Find the project folder while allowing the script to be stored in Week 3."""
    script_dir = Path(__file__).resolve().parent
    candidates = [script_dir, script_dir.parent]

    for candidate in candidates:
        if (candidate / "data" / "processed").exists() or (candidate / "data" / "raw").exists():
            return candidate
        if candidate.name.lower() == "ufc_event_pipeline_project":
            return candidate

    # A Week 3 folder is normally stored directly inside the main project folder.
    if script_dir.name.lower().startswith("week_"):
        return script_dir.parent

    # If no project structure exists yet, keep outputs self-contained next to script.
    return script_dir


PROJECT_DIR = locate_project_dir()
RAW_DIR = PROJECT_DIR / "data" / "raw"
PROCESSED_DIR = PROJECT_DIR / "data" / "processed"
ANALYTICS_DIR = PROJECT_DIR / "data" / "analytics"
QUALITY_DIR = PROJECT_DIR / "data" / "quality"
LOG_DIR = PROJECT_DIR / "logs"

for folder in [RAW_DIR, PROCESSED_DIR, ANALYTICS_DIR, QUALITY_DIR, LOG_DIR]:
    folder.mkdir(parents=True, exist_ok=True)

RAW_SNAPSHOT_PATH = RAW_DIR / "ufc_events_api_raw.csv"
QUALITY_REPORT_PATH = QUALITY_DIR / "week3_data_quality_report.csv"


def configure_logging() -> None:
    """Send readable pipeline messages to both the terminal and a log file."""
    log_path = LOG_DIR / "week3_etl_pipeline.log"
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s",
        handlers=[
            logging.FileHandler(log_path, mode="a", encoding="utf-8"),
            logging.StreamHandler(sys.stdout),
        ],
        force=True,
    )


# ---------------------------------------------------------------------------
# General helpers
# ---------------------------------------------------------------------------


def is_blank(value: Any) -> bool:
    """Return True for null or empty text values."""
    if pd.isna(value):
        return True
    return str(value).strip() == ""


def clean_text(value: Any) -> Any:
    """Trim repeated whitespace and convert empty values to pandas NA."""
    if pd.isna(value):
        return pd.NA
    text = re.sub(r"\s+", " ", str(value)).strip()
    return text if text else pd.NA


def normalized_key(value: Any) -> Any:
    """Create a lowercase, accent-insensitive key for fighter-name matching."""
    if is_blank(value):
        return pd.NA

    text = unicodedata.normalize("NFKD", str(value))
    text = "".join(char for char in text if not unicodedata.combining(char))
    text = text.lower().replace("&", " and ")
    text = re.sub(r"[^a-z0-9]+", " ", text)
    return re.sub(r"\s+", " ", text).strip()


def ensure_columns(df: pd.DataFrame, columns: Iterable[str]) -> pd.DataFrame:
    """Add missing columns as nulls and return them in a predictable order."""
    output = df.copy()
    for column in columns:
        if column not in output.columns:
            output[column] = pd.NA
    return output[list(columns)]


def serialize_dates_for_csv(df: pd.DataFrame) -> pd.DataFrame:
    """Copy a dataframe and format datetime columns for easy CSV use."""
    output = df.copy()
    for column in output.columns:
        if pd.api.types.is_datetime64_any_dtype(output[column]):
            output[column] = output[column].dt.strftime("%Y-%m-%d")
    return output


# ---------------------------------------------------------------------------
# 1. Extract: TheSportsDB API
# ---------------------------------------------------------------------------


def fetch_json(endpoint: str, params: dict[str, Any]) -> dict[str, Any]:
    """Request JSON with retries and clear error logging."""
    query = urlencode(params)
    url = f"{API_BASE_URL}/{endpoint}?{query}"
    request = Request(url, headers={"User-Agent": "UFC-Event-Analytics-ETL/1.0"})

    for attempt in range(1, MAX_API_ATTEMPTS + 1):
        try:
            with urlopen(request, timeout=HTTP_TIMEOUT_SECONDS) as response:
                payload = response.read().decode("utf-8")
                return json.loads(payload)
        except (HTTPError, URLError, TimeoutError, json.JSONDecodeError) as exc:
            logging.warning(
                "API request failed on attempt %s/%s for %s: %s",
                attempt,
                MAX_API_ATTEMPTS,
                endpoint,
                exc,
            )
            if attempt < MAX_API_ATTEMPTS:
                time.sleep(attempt * 2)

    raise RuntimeError(f"API request failed after {MAX_API_ATTEMPTS} attempts: {url}")

def fetch_upcoming_ufc_events_by_day(
    extracted_at: str,
    days_ahead: int = 120,
) -> list[pd.DataFrame]:
    """
    Retrieve upcoming UFC events using the free Schedule Day endpoint.

    Why this is needed:
    - The free eventsnextleague.php endpoint returns only one upcoming event.
    - eventsday.php allows a date plus an optional league filter.
    - A short pause keeps requests below the free API rate limit.
    """
    daily_frames: list[pd.DataFrame] = []
    start_date = datetime.now(timezone.utc).date()

    logging.info(
        "Scanning %s future calendar days for UFC league ID %s.",
        days_ahead + 1,
        UFC_LEAGUE_ID,
    )

    for day_offset in range(days_ahead + 1):
        scan_date = start_date + timedelta(days=day_offset)

        try:
            payload = fetch_json(
                "eventsday.php",
                {
                    "d": scan_date.isoformat(),
                    "l": UFC_LEAGUE_ID,
                },
            )

            events = payload.get("events") or []

            if events:
                frame = pd.DataFrame(events)

                if not frame.empty:
                    frame["source_endpoint"] = "eventsday.php"
                    frame["extracted_at_utc"] = extracted_at
                    daily_frames.append(frame)

                    logging.info(
                        "Daily schedule scan: %s returned %s UFC event record(s).",
                        scan_date.isoformat(),
                        len(frame),
                    )

        except Exception as exc:
            logging.warning(
                "Daily schedule scan failed for %s: %s",
                scan_date.isoformat(),
                exc,
            )

        # Free users are limited to 30 API requests per minute.
        time.sleep(2.1)

    logging.info(
        "Daily schedule scan completed with %s non-empty response frame(s).",
        len(daily_frames),
    )

    return daily_frames

def extract_api_events() -> pd.DataFrame:
    """Extract UFC seasons plus the next scheduled UFC league event."""
    frames: list[pd.DataFrame] = []
    extracted_at = datetime.now(timezone.utc).isoformat()

    logging.info("Extracting UFC events for league ID %s.", UFC_LEAGUE_ID)
    logging.info("Season extraction range: %s through %s.", START_YEAR, END_YEAR)

    for season_year in range(START_YEAR, END_YEAR + 1):
        try:
            payload = fetch_json(
                "eventsseason.php",
                {"id": UFC_LEAGUE_ID, "s": str(season_year)},
            )
            events = payload.get("events") or []
            if events:
                frame = pd.DataFrame(events)
                frame["source_endpoint"] = "eventsseason.php"
                frame["source_season"] = str(season_year)
                frame["extracted_at_utc"] = extracted_at
                frames.append(frame)
            logging.info("Season %s: extracted %s event records.", season_year, len(events))
        except RuntimeError as exc:
            # A single season failure should not automatically discard all successful seasons.
            logging.error("Season %s extraction failed: %s", season_year, exc)

    try:
        payload = fetch_json("eventsnextleague.php", {"id": UFC_LEAGUE_ID})
        upcoming_events = payload.get("events") or []
        if upcoming_events:
            frame = pd.DataFrame(upcoming_events)
            frame["source_endpoint"] = "eventsnextleague.php"
            frame["source_season"] = pd.NA
            frame["extracted_at_utc"] = extracted_at
            frames.append(frame)
        logging.info("Upcoming endpoint: extracted %s event records.", len(upcoming_events))
    except RuntimeError as exc:
        logging.error("Upcoming-event extraction failed: %s", exc)

    daily_upcoming_frames = fetch_upcoming_ufc_events_by_day(
        extracted_at=extracted_at,
        days_ahead=120,
    )
    frames.extend(daily_upcoming_frames)

    if not frames:
        raise RuntimeError("TheSportsDB extraction returned no event records.")

    extracted = pd.concat(frames, ignore_index=True, sort=False)
    if "idEvent" in extracted.columns:
        extracted = extracted.drop_duplicates(
            subset=["idEvent"],
            keep="last",
        ).reset_index(drop=True)
    logging.info("API extraction produced %s rows before deduplication.", len(extracted))
    return extracted


def merge_incremental_raw_snapshot(incoming: pd.DataFrame) -> pd.DataFrame:
    """Merge incoming records with a prior raw snapshot by idEvent."""
    incoming = incoming.copy()
    incoming["idEvent"] = incoming.get("idEvent", pd.Series(dtype="object")).astype("string")
    incoming = incoming.dropna(subset=["idEvent"])

    if RAW_SNAPSHOT_PATH.exists():
        prior = pd.read_csv(RAW_SNAPSHOT_PATH, dtype={"idEvent": "string"})
        logging.info("Loaded prior raw snapshot with %s rows.", len(prior))
        combined = pd.concat([prior, incoming], ignore_index=True, sort=False)
    else:
        logging.info("No prior raw snapshot found. Creating the first snapshot.")
        combined = incoming

    if "extracted_at_utc" not in combined.columns:
        combined["extracted_at_utc"] = datetime.now(timezone.utc).isoformat()

    combined["extracted_at_utc"] = combined["extracted_at_utc"].astype("string")
    combined = combined.sort_values("extracted_at_utc", na_position="first")
    combined = combined.drop_duplicates(subset=["idEvent"], keep="last")
    combined = combined.sort_values("idEvent").reset_index(drop=True)
    combined.to_csv(RAW_SNAPSHOT_PATH, index=False)

    logging.info("Incremental raw snapshot now contains %s unique events.", len(combined))
    return combined


def extract_with_snapshot_fallback() -> pd.DataFrame:
    """Use live API extraction; fall back to a prior raw snapshot if needed."""
    try:
        incoming = extract_api_events()
        return merge_incremental_raw_snapshot(incoming)
    except RuntimeError as exc:
        if RAW_SNAPSHOT_PATH.exists():
            logging.warning("Live extraction failed. Using existing raw snapshot: %s", exc)
            return pd.read_csv(RAW_SNAPSHOT_PATH, dtype={"idEvent": "string"})
        raise


# ---------------------------------------------------------------------------
# 2. Clean and normalize API data
# ---------------------------------------------------------------------------

def remove_trailing_rematch_number_from_parsed_fighter(value: object) -> str:
    """
    Remove a trailing rematch number only from a fighter name parsed from
    an event title, such as 'Adesanya 2' -> 'Adesanya'.

    Do not apply this function globally. Values such as 'Fighter 1' and
    'Fighter 2' are valid fighter-position labels and must remain unchanged.
    """
    cleaned = re.sub(r"\s+", " ", str(value or "")).strip()
    return re.sub(r"\s+\d+$", "", cleaned).strip()

def fallback_fighters_from_event_name(event_name: Any) -> tuple[Any, Any]:
    """Extract the two names from an event title only when API fighter fields are absent."""
    if is_blank(event_name) or " vs " not in str(event_name).lower():
        return pd.NA, pd.NA

    parts = re.split(r"\s+vs\.?\s+", str(event_name), maxsplit=1, flags=re.IGNORECASE)
    if len(parts) != 2:
        return pd.NA, pd.NA

    fighter_1 = parts[0].strip()
    fighter_2 = parts[1].strip()

    prefix_patterns = [
        r"^UFC\s+Fight\s+Night\s*\d*\s*",
        r"^UFC\s+on\s+ESPN\s*\d*\s*",
        r"^UFC\s+on\s+ABC\s*\d*\s*",
        r"^UFC\s+on\s+FOX\s*\d*\s*",
        r"^UFC\s*\d+\s*",
    ]

    for pattern in prefix_patterns:
        fighter_1 = re.sub(pattern, "", fighter_1, flags=re.IGNORECASE).strip()

    fighter_2 = remove_trailing_rematch_number_from_parsed_fighter(fighter_2)

    return clean_text(fighter_1), clean_text(fighter_2)

def classify_event_category(event_name: Any) -> str:
    """Create a dashboard-friendly event category."""
    name = "" if is_blank(event_name) else str(event_name)

    if re.search(r"UFC\s+Fight\s+Night", name, flags=re.IGNORECASE):
        return "UFC Fight Night"
    if re.search(r"UFC\s+on\s+ESPN", name, flags=re.IGNORECASE):
        return "UFC on ESPN"
    if re.search(r"UFC\s+on\s+ABC", name, flags=re.IGNORECASE):
        return "UFC on ABC"
    if re.search(r"UFC\s+on\s+FOX", name, flags=re.IGNORECASE):
        return "UFC on FOX"
    if re.search(r"^UFC\s+\d+", name, flags=re.IGNORECASE):
        return "UFC Numbered Event"
    return "Other UFC Event"


def transform_events(raw: pd.DataFrame) -> pd.DataFrame:
    """Clean API fields and derive time, location, matchup, and quality metrics."""
    events = raw.copy()

    rename_map = {
        "idEvent": "event_id",
        "strEvent": "event_name",
        "dateEvent": "event_date",
        "strHomeTeam": "fighter_1",
        "strAwayTeam": "fighter_2",
        "strCountry": "country",
        "strCity": "city",
        "strVenue": "venue",
    }
    events = events.rename(columns=rename_map)

    required_base_columns = [
        "event_id",
        "event_name",
        "event_date",
        "fighter_1",
        "fighter_2",
        "country",
        "city",
        "venue",
    ]
    for column in required_base_columns:
        if column not in events.columns:
            events[column] = pd.NA

    text_columns = ["event_name", "fighter_1", "fighter_2", "country", "city", "venue"]
    for column in text_columns:
        events[column] = events[column].map(clean_text)

    # Use the event title only as a fallback for missing fighter columns.
    fallback_pairs = events["event_name"].map(fallback_fighters_from_event_name)
    events["fighter_1"] = events["fighter_1"].fillna(fallback_pairs.map(lambda pair: pair[0]))
    events["fighter_2"] = events["fighter_2"].fillna(fallback_pairs.map(lambda pair: pair[1]))

    events["event_id"] = pd.to_numeric(events["event_id"], errors="coerce")
    events["event_date"] = pd.to_datetime(events["event_date"], errors="coerce")
    events = events.dropna(subset=["event_id", "event_name", "event_date"])
    events["event_id"] = events["event_id"].astype("int64")
    events = events.drop_duplicates(subset=["event_id"], keep="last")

    today = pd.Timestamp(date.today())
    events["event_year"] = events["event_date"].dt.year.astype("Int64")
    events["event_month"] = events["event_date"].dt.month.astype("Int64")
    events["event_month_name"] = events["event_date"].dt.month_name()
    events["event_quarter"] = "Q" + events["event_date"].dt.quarter.astype("Int64").astype("string")
    events["event_day_of_week"] = events["event_date"].dt.day_name()
    events["event_type"] = events["event_date"].map(lambda value: "Upcoming" if value >= today else "Past")
    events["event_category"] = events["event_name"].map(classify_event_category)

    events["event_location"] = events.apply(
        lambda row: ", ".join(
            [str(value) for value in [row["city"], row["country"]] if not is_blank(value)]
        )
        or pd.NA,
        axis=1,
    )

    available_media_columns = [column for column in EVENT_MEDIA_SOURCE_COLUMNS if column in events.columns]
    if available_media_columns:
        events["media_available"] = events[available_media_columns].apply(
            lambda row: "Yes" if any(not is_blank(value) for value in row) else "No",
            axis=1,
        )
    else:
        events["media_available"] = "No"

    events["matchup"] = events.apply(
        lambda row: (
            f"{row['fighter_1']} vs {row['fighter_2']}"
            if not is_blank(row["fighter_1"]) and not is_blank(row["fighter_2"])
            else pd.NA
        ),
        axis=1,
    )

    events["record_quality_score"] = events[QUALITY_FIELDS].apply(
        lambda row: round(sum(not is_blank(value) for value in row) / len(QUALITY_FIELDS), 3),
        axis=1,
    )
    events["record_quality_status"] = events["record_quality_score"].map(
        lambda score: "Complete" if score >= 0.85 else ("Review Recommended" if score >= 0.70 else "Needs Review")
    )

    events = events.sort_values(["event_date", "event_id"]).reset_index(drop=True)
    logging.info("Transformation created %s clean UFC event records.", len(events))
    return events


# ---------------------------------------------------------------------------
# 3. Transform relational tables and optional UFCStats enrichment
# ---------------------------------------------------------------------------


def load_optional_fighter_enrichment() -> pd.DataFrame:
    """Normalize the existing UFCStats enrichment file when one is available."""
    candidate_paths = [
        PROCESSED_DIR / "ufc_fighter_stats_enrichment_clean.csv",
        RAW_DIR / "ufc_fighter_stats_enrichment.csv",
    ]
    source_path = next((path for path in candidate_paths if path.exists()), None)

    if source_path is None:
        logging.warning(
            "No UFCStats enrichment CSV was found. The pipeline will continue with an empty enrichment table."
        )
        empty = pd.DataFrame(columns=FIGHTER_STATS_COLUMNS)
        return empty

    stats = pd.read_csv(source_path)
    logging.info("Loaded UFCStats enrichment source: %s (%s rows).", source_path, len(stats))

    # Accommodate minor naming differences from earlier project steps.
    rename_map = {
        "fighter_name": "fighter",
        "full_name": "fighter_full_name",
        "url": "ufcstats_url",
    }
    stats = stats.rename(columns={key: value for key, value in rename_map.items() if key in stats.columns})
    stats = ensure_columns(stats, FIGHTER_STATS_COLUMNS)

    for column in [
        "fighter",
        "fighter_full_name",
        "ufcstats_url",
        "record",
        "height",
        "weight",
        "reach",
        "stance",
        "str_acc",
        "str_def",
        "td_acc",
        "td_def",
        "pull_status",
    ]:
        stats[column] = stats[column].map(clean_text)

    stats["dob"] = pd.to_datetime(stats["dob"], errors="coerce")
    for column in ["slpm", "sapm", "td_avg", "sub_avg"]:
        stats[column] = pd.to_numeric(stats[column], errors="coerce")

    stats = stats.dropna(subset=["fighter"])
    stats["fighter_key"] = stats["fighter"].map(normalized_key)
    stats = stats.drop_duplicates(subset=["fighter_key"], keep="last")
    stats = stats.drop(columns=["fighter_key"])
    stats = stats.sort_values("fighter").reset_index(drop=True)
    return stats


def build_relational_tables(
    events: pd.DataFrame,
    fighter_stats_enrichment: pd.DataFrame,
) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """Create dim_events, dim_fighters, fact appearances, and fighter stats tables."""
    dim_events = ensure_columns(events, DIM_EVENTS_COLUMNS)

    fighter_1 = events[
        [
            "event_id",
            "event_name",
            "event_date",
            "event_year",
            "event_type",
            "event_category",
            "country",
            "venue",
            "fighter_1",
        ]
    ].rename(columns={"fighter_1": "fighter"})
    fighter_1["fighter_position"] = "Fighter 1"

    fighter_2 = events[
        [
            "event_id",
            "event_name",
            "event_date",
            "event_year",
            "event_type",
            "event_category",
            "country",
            "venue",
            "fighter_2",
        ]
    ].rename(columns={"fighter_2": "fighter"})
    fighter_2["fighter_position"] = "Fighter 2"

    appearances = pd.concat([fighter_1, fighter_2], ignore_index=True)
    appearances["fighter"] = appearances["fighter"].map(clean_text)
    appearances = appearances.dropna(subset=["event_id", "fighter"])
    appearances = appearances.drop_duplicates(subset=["event_id", "fighter_position"], keep="last")
    appearances = appearances.sort_values(["event_id", "fighter_position"]).reset_index(drop=True)
    appearances.insert(0, "appearance_id", range(1, len(appearances) + 1))
    fact_fighter_appearances = ensure_columns(appearances, FACT_APPEARANCES_COLUMNS)

    stats = ensure_columns(fighter_stats_enrichment, FIGHTER_STATS_COLUMNS)
    stats["fighter"] = stats["fighter"].map(clean_text)
    stats = stats.dropna(subset=["fighter"])
    stats["fighter_key"] = stats["fighter"].map(normalized_key)
    stats = stats.drop_duplicates(subset=["fighter_key"], keep="last")

    appearance_fighters = pd.DataFrame({"fighter": fact_fighter_appearances["fighter"].dropna().unique()})
    enrichment_fighters = pd.DataFrame({"fighter": stats["fighter"].dropna().unique()})
    all_fighters = pd.concat([appearance_fighters, enrichment_fighters], ignore_index=True)
    all_fighters["fighter"] = all_fighters["fighter"].map(clean_text)
    all_fighters = all_fighters.dropna(subset=["fighter"])
    all_fighters["fighter_key"] = all_fighters["fighter"].map(normalized_key)
    all_fighters = all_fighters.drop_duplicates(subset=["fighter_key"], keep="first")

    display_lookup = stats[["fighter_key", "fighter_full_name"]].copy()
    display_lookup = display_lookup.drop_duplicates(subset=["fighter_key"], keep="last")
    dim_fighters = all_fighters.merge(display_lookup, on="fighter_key", how="left")
    dim_fighters["fighter_display_name"] = dim_fighters["fighter_full_name"].fillna(dim_fighters["fighter"])
    dim_fighters = dim_fighters[DIM_FIGHTERS_COLUMNS]
    dim_fighters = dim_fighters.sort_values("fighter_display_name").reset_index(drop=True)

    # Use one canonical fighter value everywhere. The API may use minor text
    # variations for the same fighter across events, such as capitalization,
    # accents, or punctuation differences. dim_fighters keeps one primary-key
    # value per normalized fighter key, so the fact table and enrichment table
    # must be aligned to that canonical value before foreign-key validation.
    canonical_lookup = dim_fighters[["fighter", "fighter_key"]].rename(columns={"fighter": "canonical_fighter"})

    fact_fighter_appearances["fighter_key"] = fact_fighter_appearances["fighter"].map(normalized_key)
    fact_fighter_appearances = fact_fighter_appearances.merge(canonical_lookup, on="fighter_key", how="left")
    fact_fighter_appearances["fighter"] = fact_fighter_appearances["canonical_fighter"].fillna(
        fact_fighter_appearances["fighter"]
    )
    fact_fighter_appearances = fact_fighter_appearances.drop(columns=["fighter_key", "canonical_fighter"])
    fact_fighter_appearances = ensure_columns(fact_fighter_appearances, FACT_APPEARANCES_COLUMNS)
    fact_fighter_appearances = fact_fighter_appearances.sort_values(
        ["event_id", "fighter_position"]
    ).reset_index(drop=True)

    stats = stats.merge(canonical_lookup, on="fighter_key", how="left")
    stats["fighter"] = stats["canonical_fighter"].fillna(stats["fighter"])
    stats = stats.drop(columns=["fighter_key", "canonical_fighter"])
    stats = ensure_columns(stats, FIGHTER_STATS_COLUMNS)
    stats = stats.sort_values("fighter").reset_index(drop=True)

    # Final foreign-key safety pass. A few API values may contain unusual
    # characters that normalize to a blank or otherwise cannot be matched by
    # the canonical-key merge. Preserve those exact cleaned values in the
    # dimension so every appearance row still has a valid relationship.
    appearance_values = set(fact_fighter_appearances["fighter"].dropna())
    dimension_values = set(dim_fighters["fighter"].dropna())
    missing_dimension_fighters = sorted(appearance_values - dimension_values)

    if missing_dimension_fighters:
        logging.warning(
            "Adding %s fighter values to dim_fighters during the final foreign-key safety pass. Sample: %s",
            len(missing_dimension_fighters),
            missing_dimension_fighters[:10],
        )
        additions = pd.DataFrame({"fighter": missing_dimension_fighters})
        additions["fighter_key"] = additions["fighter"].map(normalized_key)
        additions["fighter_display_name"] = additions["fighter"]
        dim_fighters = pd.concat([dim_fighters, additions], ignore_index=True)
        dim_fighters = dim_fighters.drop_duplicates(subset=["fighter"], keep="first")
        dim_fighters = dim_fighters.sort_values("fighter_display_name").reset_index(drop=True)

    logging.info("dim_events rows: %s", len(dim_events))
    logging.info("dim_fighters rows: %s", len(dim_fighters))
    logging.info("fact_fighter_appearances rows: %s", len(fact_fighter_appearances))
    logging.info("fighter_stats_enrichment rows: %s", len(stats))

    return dim_events, dim_fighters, fact_fighter_appearances, stats


# ---------------------------------------------------------------------------
# 4. Data-quality validation
# ---------------------------------------------------------------------------


def validate_data(
    dim_events: pd.DataFrame,
    dim_fighters: pd.DataFrame,
    fact_fighter_appearances: pd.DataFrame,
    fighter_stats_enrichment: pd.DataFrame,
) -> pd.DataFrame:
    """Run documented quality checks and stop the pipeline for critical failures."""
    results: list[dict[str, Any]] = []

    def add_check(name: str, passed: bool, details: str, severity: str = "ERROR") -> None:
        results.append(
            {
                "check_name": name,
                "status": "PASS" if passed else "FAIL",
                "severity": severity,
                "details": details,
                "checked_at_utc": datetime.now(timezone.utc).isoformat(),
            }
        )
        log_method = logging.info if passed else (logging.warning if severity == "WARNING" else logging.error)
        log_method("Data-quality check %-45s %s | %s", name, "PASS" if passed else "FAIL", details)

    add_check(
        "events_table_not_empty",
        len(dim_events) > 0,
        f"dim_events contains {len(dim_events)} rows.",
    )

    null_event_ids = int(dim_events["event_id"].isna().sum())
    add_check(
        "event_primary_key_not_null",
        null_event_ids == 0,
        f"Null event_id values: {null_event_ids}.",
    )

    duplicate_event_ids = int(dim_events["event_id"].duplicated().sum())
    add_check(
        "event_primary_key_unique",
        duplicate_event_ids == 0,
        f"Duplicate event_id values: {duplicate_event_ids}.",
    )

    null_event_dates = int(dim_events["event_date"].isna().sum())
    add_check(
        "event_date_valid",
        null_event_dates == 0,
        f"Null or invalid event dates: {null_event_dates}.",
    )

    null_fighter_keys = int(dim_fighters["fighter"].isna().sum())
    duplicate_fighters = int(dim_fighters["fighter"].duplicated().sum())
    add_check(
        "fighter_primary_key_not_null",
        null_fighter_keys == 0,
        f"Null fighter values: {null_fighter_keys}.",
    )
    add_check(
        "fighter_primary_key_unique",
        duplicate_fighters == 0,
        f"Duplicate fighter values: {duplicate_fighters}.",
    )

    duplicate_appearance_pairs = int(
        fact_fighter_appearances.duplicated(subset=["event_id", "fighter_position"]).sum()
    )
    add_check(
        "appearance_event_position_unique",
        duplicate_appearance_pairs == 0,
        f"Duplicate event_id + fighter_position rows: {duplicate_appearance_pairs}.",
    )

       # Completed events must contain exactly two fighter appearance rows.
    # Future events may be published before the headline matchup is announced.
    fighter_row_counts = (
        fact_fighter_appearances.groupby("event_id")
        .size()
        .to_dict()
    )

    fighter_rule_check = dim_events[
        ["event_id", "event_date", "event_name"]
    ].copy()

    fighter_rule_check["event_date"] = pd.to_datetime(
        fighter_rule_check["event_date"],
        errors="coerce",
    ).dt.date

    fighter_rule_check["fighter_rows"] = (
        fighter_rule_check["event_id"]
        .map(fighter_row_counts)
        .fillna(0)
        .astype(int)
    )

    past_fighter_rule_failures = fighter_rule_check[
        (fighter_rule_check["event_date"] < date.today())
        & (fighter_rule_check["fighter_rows"] != 2)
    ]

    upcoming_matchups_pending = fighter_rule_check[
        (fighter_rule_check["event_date"] >= date.today())
        & (fighter_rule_check["fighter_rows"] != 2)
    ]

    add_check(
        "two_fighter_rows_per_past_event",
        past_fighter_rule_failures.empty,
        f"Past events without exactly two fighter rows: "
        f"{len(past_fighter_rule_failures)}. "
        f"Sample IDs: "
        f"{past_fighter_rule_failures['event_id'].head(10).tolist()}",
        severity="ERROR",
    )

    add_check(
        "upcoming_matchups_pending",
        upcoming_matchups_pending.empty,
        f"Upcoming events waiting for two announced fighters: "
        f"{len(upcoming_matchups_pending)}. "
        f"Sample IDs: "
        f"{upcoming_matchups_pending['event_id'].head(10).tolist()}",
        severity="WARNING",
    )

    expected_positions = {"Fighter 1", "Fighter 2"}
    actual_positions = set(fact_fighter_appearances["fighter_position"].dropna().unique())
    add_check(
        "fighter_positions_standardized",
        actual_positions == expected_positions,
        f"Observed fighter_position values: {sorted(actual_positions)}.",
    )

    event_orphans = sorted(set(fact_fighter_appearances["event_id"]) - set(dim_events["event_id"]))
    add_check(
        "appearance_event_foreign_key_valid",
        len(event_orphans) == 0,
        f"Appearance rows with missing dim_events IDs: {len(event_orphans)}.",
    )

    fighter_orphans = sorted(
        set(fact_fighter_appearances["fighter"].dropna())
        - set(dim_fighters["fighter"].dropna())
    )
    add_check(
        "appearance_fighter_foreign_key_valid",
        len(fighter_orphans) == 0,
        f"Appearance fighters missing from dim_fighters: {len(fighter_orphans)}. "
        f"Sample fighters: {fighter_orphans[:10]}",
    )

    enrichment_orphans = sorted(set(fighter_stats_enrichment["fighter"]) - set(dim_fighters["fighter"]))
    add_check(
        "enrichment_fighter_foreign_key_valid",
        len(enrichment_orphans) == 0,
        f"Enrichment fighters missing from dim_fighters: {len(enrichment_orphans)}.",
    )

    incomplete_quality_status = int(dim_events["record_quality_status"].isna().sum())
    add_check(
        "quality_status_populated",
        incomplete_quality_status == 0,
        f"Events missing record_quality_status: {incomplete_quality_status}.",
    )

    if fighter_stats_enrichment.empty:
        add_check(
            "fighter_enrichment_available",
            False,
            "No optional UFCStats enrichment source was found. Core event tables remain valid.",
            severity="WARNING",
        )
    else:
        pull_status_success = int(
            fighter_stats_enrichment["pull_status"].astype("string").str.lower().isin(["success", "successful", "pulled"]).sum()
        )
        add_check(
            "fighter_enrichment_available",
            True,
            f"Enrichment table contains {len(fighter_stats_enrichment)} rows; "
            f"{pull_status_success} rows have an explicitly successful pull status.",
            severity="WARNING",
        )

    report = pd.DataFrame(results)
    report.to_csv(QUALITY_REPORT_PATH, index=False)
    logging.info("Saved data-quality report: %s", QUALITY_REPORT_PATH)

    critical_failures = report[(report["status"] == "FAIL") & (report["severity"] == "ERROR")]
    if not critical_failures.empty:
        failed_checks = ", ".join(critical_failures["check_name"].tolist())
        raise ValueError(f"Pipeline stopped because critical data-quality checks failed: {failed_checks}")

    return report


# ---------------------------------------------------------------------------
# 5. CSV exports and analytics application preparation
# ---------------------------------------------------------------------------


def export_csv_outputs(
    events_master: pd.DataFrame,
    dim_events: pd.DataFrame,
    dim_fighters: pd.DataFrame,
    fact_fighter_appearances: pd.DataFrame,
    fighter_stats_enrichment: pd.DataFrame,
    quality_report: pd.DataFrame,
) -> None:
    """Export reusable processed data and final Power BI-ready data products."""
    # Long-format metrics table supports the existing Power BI fighter performance chart.
    # Each fighter receives one row per metric so that the visual can use metric as
    # the category and value as the numeric field.
    metrics_source = fighter_stats_enrichment.copy()
    if "fighter_full_name" not in metrics_source.columns:
        metrics_source["fighter_full_name"] = metrics_source["fighter"]
    metrics_source["fighter_full_name"] = metrics_source["fighter_full_name"].fillna(
        metrics_source["fighter"]
    )
    fighter_metrics_long = metrics_source.melt(
        id_vars=["fighter", "fighter_full_name"],
        value_vars=["slpm", "sapm", "td_avg", "sub_avg"],
        var_name="metric",
        value_name="value",
    )
    fighter_metrics_long["value"] = pd.to_numeric(
        fighter_metrics_long["value"], errors="coerce"
    )
    fighter_metrics_long = fighter_metrics_long.dropna(subset=["fighter", "metric", "value"])
    fighter_metrics_long = fighter_metrics_long.sort_values(
        ["fighter_full_name", "metric"]
    ).reset_index(drop=True)

    processed_outputs = {
        PROCESSED_DIR / "ufc_events_master.csv": events_master,
        PROCESSED_DIR / "ufc_events_data_quality_master.csv": events_master,
        PROCESSED_DIR / "dim_events.csv": dim_events,
        PROCESSED_DIR / "dim_fighters.csv": dim_fighters,
        PROCESSED_DIR / "ufc_fighter_appearances.csv": fact_fighter_appearances,
        PROCESSED_DIR / "ufc_fighter_stats_enrichment_clean.csv": fighter_stats_enrichment,
        PROCESSED_DIR / "ufc_fighter_metrics_long.csv": fighter_metrics_long,
    }

    for path, dataframe in processed_outputs.items():
        serialize_dates_for_csv(dataframe).to_csv(path, index=False)
        logging.info("Saved processed output: %s (%s rows).", path, len(dataframe))

    # Flat event output supports event-level visuals already built in Power BI.
    powerbi_events = events_master.copy()

    # Flat fighter output supports fighter slicers and fighter-level visuals.
    powerbi_fighters = fact_fighter_appearances.merge(dim_fighters, on="fighter", how="left")
    powerbi_fighters = powerbi_fighters.merge(fighter_stats_enrichment, on="fighter", how="left")

    # Aggregated products demonstrate transformation logic and simplify dashboard visuals.
    powerbi_event_summary = (
        events_master.groupby(["event_year", "event_category", "event_type"], dropna=False)
        .agg(
            event_count=("event_id", "nunique"),
            average_record_quality_score=("record_quality_score", "mean"),
            events_with_media=("media_available", lambda series: int((series == "Yes").sum())),
        )
        .reset_index()
        .sort_values(["event_year", "event_category", "event_type"])
    )
    powerbi_event_summary["average_record_quality_score"] = (
        powerbi_event_summary["average_record_quality_score"].round(3)
    )

    powerbi_fighter_summary = (
        powerbi_fighters.groupby(["fighter", "fighter_display_name"], dropna=False)
        .agg(
            event_appearances=("event_id", "nunique"),
            first_event_date=("event_date", "min"),
            latest_event_date=("event_date", "max"),
            enriched_profile_available=("ufcstats_url", lambda series: "Yes" if series.notna().any() else "No"),
        )
        .reset_index()
        .sort_values(["event_appearances", "fighter_display_name"], ascending=[False, True])
    )

    serialize_dates_for_csv(powerbi_events).to_csv(
        ANALYTICS_DIR / "powerbi_ufc_events.csv",
        index=False,
    )
    serialize_dates_for_csv(powerbi_fighters).to_csv(
        ANALYTICS_DIR / "powerbi_fighter_analytics.csv",
        index=False,
    )
    serialize_dates_for_csv(powerbi_event_summary).to_csv(
        ANALYTICS_DIR / "powerbi_event_summary_by_year_category.csv",
        index=False,
    )
    serialize_dates_for_csv(powerbi_fighter_summary).to_csv(
        ANALYTICS_DIR / "powerbi_fighter_summary.csv",
        index=False,
    )
    serialize_dates_for_csv(fighter_metrics_long).to_csv(
        ANALYTICS_DIR / "powerbi_fighter_metrics_long.csv",
        index=False,
    )
    quality_report.to_csv(ANALYTICS_DIR / "powerbi_data_quality_report.csv", index=False)

    logging.info("Power BI-ready datasets saved in: %s", ANALYTICS_DIR)


# ---------------------------------------------------------------------------
# 6. Optional PostgreSQL / Supabase loading
# ---------------------------------------------------------------------------


def load_to_postgresql(
    dim_events: pd.DataFrame,
    dim_fighters: pd.DataFrame,
    fact_fighter_appearances: pd.DataFrame,
    fighter_stats_enrichment: pd.DataFrame,
) -> None:
    """Incrementally refresh Supabase PostgreSQL only when credentials are configured."""
    database_url = os.getenv("SUPABASE_DB_URL", "").strip()
    if not database_url:
        logging.info(
            "SUPABASE_DB_URL is not configured. CSV-only mode completed successfully; database loading was skipped."
        )
        return

    try:
        from sqlalchemy import create_engine, text
        from sqlalchemy.pool import NullPool
    except ImportError as exc:
        raise RuntimeError(
            "Database loading was requested, but SQLAlchemy is unavailable. "
            "Install sqlalchemy and psycopg2-binary."
        ) from exc

    engine = create_engine(database_url, poolclass=NullPool, future=True)

    ddl_statements = [
        """
        CREATE TABLE IF NOT EXISTS dim_events (
            event_id BIGINT PRIMARY KEY,
            event_name TEXT,
            event_date DATE,
            event_year INTEGER,
            event_month INTEGER,
            event_month_name TEXT,
            event_quarter TEXT,
            event_day_of_week TEXT,
            event_type TEXT,
            event_category TEXT,
            country TEXT,
            city TEXT,
            venue TEXT,
            event_location TEXT,
            media_available TEXT,
            record_quality_score NUMERIC,
            record_quality_status TEXT
        );
        """,
        """
        CREATE TABLE IF NOT EXISTS dim_fighters (
            fighter TEXT PRIMARY KEY,
            fighter_key TEXT,
            fighter_display_name TEXT
        );
        """,
        """
        CREATE TABLE IF NOT EXISTS fact_fighter_appearances (
            appearance_id SERIAL PRIMARY KEY,
            event_id BIGINT REFERENCES dim_events(event_id),
            fighter TEXT REFERENCES dim_fighters(fighter),
            event_name TEXT,
            event_date DATE,
            event_year INTEGER,
            event_type TEXT,
            event_category TEXT,
            country TEXT,
            venue TEXT,
            fighter_position TEXT
        );
        """,
        """
        CREATE TABLE IF NOT EXISTS fighter_stats_enrichment (
            fighter TEXT REFERENCES dim_fighters(fighter),
            fighter_full_name TEXT,
            ufcstats_url TEXT,
            record TEXT,
            height TEXT,
            weight TEXT,
            reach TEXT,
            stance TEXT,
            dob DATE,
            slpm NUMERIC,
            str_acc TEXT,
            sapm NUMERIC,
            str_def TEXT,
            td_avg NUMERIC,
            td_acc TEXT,
            td_def TEXT,
            sub_avg NUMERIC,
            pull_status TEXT
        );
        """,
    ]

    dim_events_db = dim_events.copy()
    dim_fighters_db = dim_fighters.copy()
    fact_db = fact_fighter_appearances.drop(columns=["appearance_id"]).copy()
    stats_db = fighter_stats_enrichment.copy()

    logging.info("Loading relational tables into PostgreSQL.")
    try:
        with engine.begin() as conn:
            for statement in ddl_statements:
                conn.execute(text(statement))

            # Pandas staging tables simplify batch upsert logic.
            dim_events_db.to_sql("stg_dim_events", conn, if_exists="replace", index=False)
            dim_fighters_db.to_sql("stg_dim_fighters", conn, if_exists="replace", index=False)
            fact_db.to_sql("stg_fact_fighter_appearances", conn, if_exists="replace", index=False)

            conn.execute(
                text(
                    """
                    INSERT INTO dim_events (
                        event_id, event_name, event_date, event_year, event_month,
                        event_month_name, event_quarter, event_day_of_week, event_type,
                        event_category, country, city, venue, event_location,
                        media_available, record_quality_score, record_quality_status
                    )
                    SELECT
                        event_id, event_name, event_date, event_year, event_month,
                        event_month_name, event_quarter, event_day_of_week, event_type,
                        event_category, country, city, venue, event_location,
                        media_available, record_quality_score, record_quality_status
                    FROM stg_dim_events
                    ON CONFLICT (event_id) DO UPDATE SET
                        event_name = EXCLUDED.event_name,
                        event_date = EXCLUDED.event_date,
                        event_year = EXCLUDED.event_year,
                        event_month = EXCLUDED.event_month,
                        event_month_name = EXCLUDED.event_month_name,
                        event_quarter = EXCLUDED.event_quarter,
                        event_day_of_week = EXCLUDED.event_day_of_week,
                        event_type = EXCLUDED.event_type,
                        event_category = EXCLUDED.event_category,
                        country = EXCLUDED.country,
                        city = EXCLUDED.city,
                        venue = EXCLUDED.venue,
                        event_location = EXCLUDED.event_location,
                        media_available = EXCLUDED.media_available,
                        record_quality_score = EXCLUDED.record_quality_score,
                        record_quality_status = EXCLUDED.record_quality_status;
                    """
                )
            )

            conn.execute(
                text(
                    """
                    INSERT INTO dim_fighters (fighter, fighter_key, fighter_display_name)
                    SELECT fighter, fighter_key, fighter_display_name
                    FROM stg_dim_fighters
                    ON CONFLICT (fighter) DO UPDATE SET
                        fighter_key = EXCLUDED.fighter_key,
                        fighter_display_name = EXCLUDED.fighter_display_name;
                    """
                )
            )

            # Refresh only affected event rows to avoid duplicate fighter appearances.
            conn.execute(
                text(
                    """
                    DELETE FROM fact_fighter_appearances
                    WHERE event_id IN (SELECT DISTINCT event_id FROM stg_fact_fighter_appearances);
                    """
                )
            )
            conn.execute(
                text(
                    """
                    INSERT INTO fact_fighter_appearances (
                        event_id, fighter, event_name, event_date, event_year,
                        event_type, event_category, country, venue, fighter_position
                    )
                    SELECT
                        event_id, fighter, event_name, event_date, event_year,
                        event_type, event_category, country, venue, fighter_position
                    FROM stg_fact_fighter_appearances;
                    """
                )
            )

            if not stats_db.empty:
                stats_db.to_sql("stg_fighter_stats_enrichment", conn, if_exists="replace", index=False)
                conn.execute(
                    text(
                        """
                        DELETE FROM fighter_stats_enrichment
                        WHERE fighter IN (SELECT DISTINCT fighter FROM stg_fighter_stats_enrichment);
                        """
                    )
                )
                conn.execute(
                    text(
                        """
                        INSERT INTO fighter_stats_enrichment (
                            fighter, fighter_full_name, ufcstats_url, record, height,
                            weight, reach, stance, dob, slpm, str_acc, sapm, str_def,
                            td_avg, td_acc, td_def, sub_avg, pull_status
                        )
                        SELECT
                            fighter, fighter_full_name, ufcstats_url, record, height,
                            weight, reach, stance, dob, slpm, str_acc, sapm, str_def,
                            td_avg, td_acc, td_def, sub_avg, pull_status
                        FROM stg_fighter_stats_enrichment;
                        """
                    )
                )
                conn.execute(text("DROP TABLE IF EXISTS stg_fighter_stats_enrichment;"))

            conn.execute(text("DROP TABLE IF EXISTS stg_fact_fighter_appearances;"))
            conn.execute(text("DROP TABLE IF EXISTS stg_dim_fighters;"))
            conn.execute(text("DROP TABLE IF EXISTS stg_dim_events;"))

        row_count_sql = """
            SELECT 'dim_events' AS table_name, COUNT(*) AS row_count FROM dim_events
            UNION ALL
            SELECT 'dim_fighters', COUNT(*) FROM dim_fighters
            UNION ALL
            SELECT 'fact_fighter_appearances', COUNT(*) FROM fact_fighter_appearances
            UNION ALL
            SELECT 'fighter_stats_enrichment', COUNT(*) FROM fighter_stats_enrichment;
        """
        with engine.connect() as conn:
            counts = pd.read_sql(text(row_count_sql), conn)
        logging.info("PostgreSQL incremental load completed successfully.\n%s", counts.to_string(index=False))
    finally:
        engine.dispose()


# ---------------------------------------------------------------------------
# 7. Orchestrate complete ETL workflow
# ---------------------------------------------------------------------------


def main() -> None:
    """Execute extraction, transformation, validation, CSV export, and optional DB load."""
    configure_logging()
    logging.info("=" * 72)
    logging.info("Starting Week 3 UFC ETL pipeline.")
    logging.info("Project folder: %s", PROJECT_DIR)

    raw_events = extract_with_snapshot_fallback()
    events_master = transform_events(raw_events)
    fighter_stats_enrichment = load_optional_fighter_enrichment()

    dim_events, dim_fighters, fact_fighter_appearances, fighter_stats_enrichment = build_relational_tables(
        events_master,
        fighter_stats_enrichment,
    )

    quality_report = validate_data(
        dim_events,
        dim_fighters,
        fact_fighter_appearances,
        fighter_stats_enrichment,
    )

    export_csv_outputs(
        events_master,
        dim_events,
        dim_fighters,
        fact_fighter_appearances,
        fighter_stats_enrichment,
        quality_report,
    )

    load_to_postgresql(
        dim_events,
        dim_fighters,
        fact_fighter_appearances,
        fighter_stats_enrichment,
    )

    logging.info("Week 3 ETL pipeline completed successfully.")
    logging.info("=" * 72)


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:  # noqa: BLE001 - top-level logging for reproducible runs
        logging.exception("Pipeline failed: %s", exc)
        raise
