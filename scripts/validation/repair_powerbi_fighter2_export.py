from __future__ import annotations

import re
import shutil
from pathlib import Path

import pandas as pd


POWERBI_EXPORT = Path("data") / "processed" / "ufc_events_master_powerbi.csv"
BACKUP_EXPORT = (
    Path("data")
    / "processed"
    / "ufc_events_master_powerbi_BEFORE_FIGHTER2_NORMALIZATION.csv"
)

TRAILING_REMATCH_NUMBER = re.compile(r"\s+\d+$")


def normalize_parsed_second_fighter(value: object) -> object:
    """
    Remove a trailing rematch number only from a parsed fighter_2 value.

    Examples:
        'Adesanya 2' -> 'Adesanya'
        'Błachowicz 2' -> 'Błachowicz'

    This function is intentionally limited to the downstream Power BI
    export's fighter_2 column. It must not be applied to fighter_position.
    """
    if pd.isna(value):
        return value

    cleaned = re.sub(r"\s+", " ", str(value)).strip()
    return TRAILING_REMATCH_NUMBER.sub("", cleaned).strip()


def main() -> None:
    if not POWERBI_EXPORT.exists():
        raise FileNotFoundError(f"Missing Power BI export: {POWERBI_EXPORT}")

    dataframe = pd.read_csv(POWERBI_EXPORT)

    if "fighter_2" not in dataframe.columns:
        raise KeyError("Expected column 'fighter_2' was not found.")

    if not BACKUP_EXPORT.exists():
        shutil.copy2(POWERBI_EXPORT, BACKUP_EXPORT)
        print(f"BACKUP CREATED: {BACKUP_EXPORT}")
    else:
        print(f"BACKUP ALREADY EXISTS: {BACKUP_EXPORT}")

    fighter_2_as_text = dataframe["fighter_2"].fillna("").astype(str).str.strip()

    affected_mask = fighter_2_as_text.str.contains(
        TRAILING_REMATCH_NUMBER,
        regex=True,
    )

    affected_rows = dataframe.loc[
        affected_mask,
        ["event_id", "event_name", "fighter_2"],
    ].copy()

    print(f"POWER BI EXPORT ROWS BEFORE FIX: {len(dataframe)}")
    print(f"ROWS REQUIRING FIGHTER_2 NORMALIZATION: {len(affected_rows)}")

    if affected_rows.empty:
        print("No downstream fighter_2 corrections were required.")
    else:
        print("\nVALUES BEFORE NORMALIZATION:")
        print(affected_rows.to_string(index=False))

        dataframe.loc[affected_mask, "fighter_2"] = (
            dataframe.loc[affected_mask, "fighter_2"]
            .map(normalize_parsed_second_fighter)
        )

    dataframe.to_csv(POWERBI_EXPORT, index=False, encoding="utf-8-sig")

    refreshed = pd.read_csv(POWERBI_EXPORT)
    refreshed_text = refreshed["fighter_2"].fillna("").astype(str).str.strip()

    remaining_mask = refreshed_text.str.contains(
        TRAILING_REMATCH_NUMBER,
        regex=True,
    )

    print(f"\nPOWER BI EXPORT ROWS AFTER FIX: {len(refreshed)}")
    print(f"REMAINING TRAILING-NUMBER FIGHTER_2 VARIANTS: {int(remaining_mask.sum())}")

    if len(refreshed) != len(dataframe):
        raise RuntimeError("Row count changed unexpectedly during the repair.")

    if remaining_mask.any():
        raise RuntimeError("Some fighter_2 variants remain after the repair.")

    print("PASS: downstream Power BI fighter_2 export normalized successfully.")


if __name__ == "__main__":
    main()
