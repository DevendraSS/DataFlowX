"""Transformation & cleaning: normalization and feature extraction."""
import re

import pandas as pd

_snake_re = re.compile(r"[^0-9a-zA-Z]+")


def _to_snake(name: str) -> str:
    name = _snake_re.sub("_", str(name).strip())
    return name.strip("_").lower() or "field"


def transform_dataframe(df: pd.DataFrame) -> pd.DataFrame:
    """Normalize a cleaned DataFrame:

      * Normalize column names to snake_case.
      * Strip surrounding whitespace from string values.
      * Feature extraction: add `_field_count` (non-null fields per row).
    """
    df = df.rename(columns={c: _to_snake(c) for c in df.columns})

    # Strip whitespace on object (string) columns
    for col in df.select_dtypes(include="object").columns:
        df[col] = df[col].map(lambda v: v.strip() if isinstance(v, str) else v)

    # Simple feature extraction
    df["_field_count"] = df.notna().sum(axis=1)
    return df


def records_from_dataframe(df: pd.DataFrame) -> list[dict]:
    """Convert a DataFrame to JSON-safe dict records for JSONB storage."""
    # to_dict via json round-trip keeps types JSON-serializable (NaN -> None)
    return df.astype(object).where(pd.notna(df), None).to_dict(orient="records")
