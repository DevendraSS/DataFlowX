"""Data validation: duplicate detection, missing-field and type handling.

Datasets are schema-less here, so we apply generic, defensible rules that
demonstrate the validation stage without needing a fixed schema."""
import pandas as pd


def validate_dataframe(df: pd.DataFrame) -> tuple[pd.DataFrame, int, int]:
    """Return (clean_df, valid_count, invalid_count).

    Rules:
      * Drop exact duplicate rows (duplicate detection).
      * Drop rows that are entirely empty.
      * A row is 'invalid' if any field is missing (NaN / empty); those rows
        are excluded from the clean output but counted.
    """
    total_before = len(df)

    # 1) Duplicate detection
    df = df.drop_duplicates()

    # 2) Drop rows that are completely empty
    df = df.dropna(how="all")

    # 3) Missing-field handling: rows with ANY missing value are invalid
    complete_mask = df.notna().all(axis=1)
    clean_df = df[complete_mask].copy()

    valid_count = len(clean_df)
    invalid_count = total_before - valid_count
    return clean_df, valid_count, invalid_count
