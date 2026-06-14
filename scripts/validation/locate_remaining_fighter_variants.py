from __future__ import annotations

import re
from pathlib import Path

import pandas as pd


SEARCH_DIRS = [
    Path("data") / "processed",
    Path("data") / "analytics",
]

TRAILING_NUMBER_PATTERN = re.compile(r"\s+\d+$")


def fighter_name_columns(dataframe: pd.DataFrame) -> list[str]:
    """Return fighter-name columns while excluding valid position labels and technical keys."""
    columns: list[str] = []

    for column in dataframe.columns:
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


def variants_in_column(series: pd.Series) -> list[str]:
    values = series.dropna().astype(str).str.strip()

    return sorted(
        {
            value
            for value in values
            if TRAILING_NUMBER_PATTERN.search(value)
        }
    )


def main() -> None:
    affected_locations = 0
    total_unique_variants_across_locations = 0

    print("=" * 96)
    print("LOCATE REMAINING TRAILING-NUMBER FIGHTER VARIANTS")
    print("=" * 96)

    for directory in SEARCH_DIRS:
        print(f"\nDIRECTORY: {directory}")

        if not directory.exists():
            print("  Directory not found. Skipping.")
            continue

        csv_files = sorted(directory.glob("*.csv"))

        if not csv_files:
            print("  No CSV files found.")
            continue

        for path in csv_files:
            dataframe = pd.read_csv(path)
            candidate_columns = fighter_name_columns(dataframe)

            for column in candidate_columns:
                variants = variants_in_column(dataframe[column])

                if not variants:
                    continue

                affected_locations += 1
                total_unique_variants_across_locations += len(variants)

                print("\n" + "-" * 96)
                print(f"FILE: {path}")
                print(f"COLUMN: {column}")
                print(f"ROWS IN FILE: {len(dataframe)}")
                print(f"UNIQUE TRAILING-NUMBER VARIANTS IN THIS COLUMN: {len(variants)}")

                for value in variants:
                    print(f"  - {value}")

    print("\n" + "=" * 96)
    print("LOCATOR SUMMARY")
    print("=" * 96)
    print(f"AFFECTED FILE/COLUMN LOCATIONS: {affected_locations}")
    print(
        "TOTAL UNIQUE VARIANTS COUNTED ACROSS AFFECTED LOCATIONS: "
        f"{total_unique_variants_across_locations}"
    )

    if affected_locations == 0:
        print("PASS: No trailing-number fighter variants remain in processed or analytics CSV exports.")
    else:
        print("REVIEW REQUIRED: inspect the listed downstream CSV exports before applying a repair.")


if __name__ == "__main__":
    main()