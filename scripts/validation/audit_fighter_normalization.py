from __future__ import annotations

import os
import re
from pathlib import Path

import pandas as pd
from sqlalchemy import create_engine, text


PROCESSED_DIR = Path("data") / "processed"

CSV_FILES = [
    PROCESSED_DIR / "dim_fighters.csv",
    PROCESSED_DIR / "ufc_fighter_appearances.csv",
    PROCESSED_DIR / "ufc_fighter_metrics_long.csv",
    PROCESSED_DIR / "ufc_fighter_stats_enrichment_clean.csv",
]

SUPABASE_TABLES = [
    "dim_fighters",
    "fact_fighter_appearances",
    "fighter_stats_enrichment",
]

TRAILING_NUMBER_PATTERN = re.compile(r"\s+\d+$")


def fighter_name_columns(df: pd.DataFrame) -> list[str]:
    """Find fighter-name fields while excluding valid position labels."""
    columns: list[str] = []

    for column in df.columns:
        normalized = column.lower()

        if "fighter" not in normalized:
            continue

        if "position" in normalized:
            continue

        if normalized.endswith("_id"):
            continue

        if normalized.endswith("_key"):
            continue

        columns.append(column)

    return columns


def trailing_number_values(series: pd.Series) -> list[str]:
    values = (
        series.dropna()
        .astype(str)
        .str.strip()
    )

    matches = sorted(
        {
            value
            for value in values
            if TRAILING_NUMBER_PATTERN.search(value)
        }
    )

    return matches


def audit_dataframe(label: str, df: pd.DataFrame) -> int:
    print("\n" + "=" * 88)
    print(label)
    print("=" * 88)
    print(f"ROWS: {len(df)}")
    print(f"COLUMNS: {list(df.columns)}")

    issue_count = 0
    candidate_columns = fighter_name_columns(df)

    if not candidate_columns:
        print("No fighter-name columns detected.")
    else:
        for column in candidate_columns:
            variants = trailing_number_values(df[column])

            print(f"\nFIGHTER-NAME COLUMN: {column}")
            print(f"TRAILING-NUMBER VARIANTS: {len(variants)}")

            if variants:
                issue_count += len(variants)

                for value in variants:
                    print(f"  - {value}")
            else:
                print("  None found.")

    if "fighter_position" in df.columns:
        positions = sorted(df["fighter_position"].dropna().astype(str).unique().tolist())

        print("\nFIGHTER POSITION VALUES:")
        print(positions)

        expected_positions = {"Fighter 1", "Fighter 2"}
        observed_positions = set(positions)

        print("POSITION LABELS VALID:", observed_positions == expected_positions)

    return issue_count


def main() -> None:
    total_issues = 0

    print("\nLOCAL CSV AUDIT")

    for path in CSV_FILES:
        if not path.exists():
            print("\n" + "=" * 88)
            print(f"MISSING CSV: {path}")
            print("=" * 88)
            total_issues += 1
            continue

        dataframe = pd.read_csv(path)
        total_issues += audit_dataframe(f"CSV: {path}", dataframe)

    database_url = os.getenv("SUPABASE_DB_URL", "").strip()

    if not database_url:
        raise SystemExit("SUPABASE_DB_URL is not configured in this terminal.")

    print("\n\nSUPABASE AUDIT")

    engine = create_engine(database_url)

    try:
        with engine.connect() as connection:
            for table in SUPABASE_TABLES:
                dataframe = pd.read_sql(text(f"SELECT * FROM {table}"), connection)
                total_issues += audit_dataframe(f"SUPABASE TABLE: {table}", dataframe)
    finally:
        engine.dispose()

    print("\n" + "=" * 88)
    print("FINAL AUDIT SUMMARY")
    print("=" * 88)
    print(f"TRAILING-NUMBER FIGHTER VARIANTS FOUND: {total_issues}")

    if total_issues == 0:
        print("PASS: No trailing-number fighter-name variants remain in the audited outputs.")
    else:
        print("REVIEW REQUIRED: trailing-number fighter-name variants still remain.")


if __name__ == "__main__":
    main()