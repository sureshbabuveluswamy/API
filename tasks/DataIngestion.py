"""
DataIngestion.py  --  Step 1.2: Data Ingestion
===============================================
Loads the public IBM "Telco Customer Churn" dataset (also published on
Kaggle as WA_Fn-UseC_-Telco-Customer-Churn.csv) and checks that it is
fit for the experiment before anything else runs:

    - the file exists (downloaded from DATA_URL if it is missing)
    - all 21 expected columns are present
    - there are enough rows for a meaningful experiment (>= MIN_ROWS)
    - customer IDs are unique

The raw file is read as-is (no type conversion) on purpose, so the next
step, BasicStats, can show the data-quality problems exactly as they
arrive from the source.

Runnable standalone:
    python tasks/DataIngestion.py
"""

import os

import pandas as pd
import requests

from common import (
    DATA_URL, EXPECTED_COLUMNS, ID_COLUMN, MIN_ROWS, RAW_DATA_PATH,
    get_logger, setup_standalone_logging,
)

logger = get_logger("DataIngestion")


def download_if_missing(path: str = RAW_DATA_PATH, url: str = DATA_URL) -> bool:
    """
    Download the raw CSV from `url` when it is not already on disk.

    Returns:
        bool: True if a download happened, False if the file was already present.
    """
    if os.path.exists(path):
        return False
    if not url:
        raise FileNotFoundError(
            f"Raw data file not found at {path} and DATA_URL is not set. "
            "Download the Telco Customer Churn CSV into data/ or set DATA_URL in .env."
        )

    logger.info("Raw file not found locally -- downloading from %s", url)
    response = requests.get(url, timeout=60)
    response.raise_for_status()
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "wb") as handle:
        handle.write(response.content)
    logger.info("Downloaded %.1f KB to %s", len(response.content) / 1024, path)
    return True


def load_raw_data(path: str = RAW_DATA_PATH) -> pd.DataFrame:
    """Read the raw CSV exactly as published (no cleaning, no type conversion)."""
    df = pd.read_csv(path)
    logger.info("Loaded %s (%.1f KB)", path, os.path.getsize(path) / 1024)
    return df


def validate_schema(df: pd.DataFrame) -> dict:
    """
    Fail fast if the file is not the dataset the pipeline expects.

    Returns:
        dict: row/column counts and duplicate-ID count for the run summary.
    """
    missing_cols = [col for col in EXPECTED_COLUMNS if col not in df.columns]
    if missing_cols:
        raise ValueError(f"Dataset is missing expected columns: {missing_cols}")

    if len(df) < MIN_ROWS:
        raise ValueError(f"Only {len(df)} rows found -- at least {MIN_ROWS} are needed for a meaningful experiment")

    duplicate_ids = int(df[ID_COLUMN].duplicated().sum())
    if duplicate_ids:
        logger.warning("%d duplicate %s values found", duplicate_ids, ID_COLUMN)

    logger.info("Schema check passed: %d rows x %d columns, %d duplicate IDs",
                df.shape[0], df.shape[1], duplicate_ids)
    return {"rows": int(df.shape[0]), "columns": int(df.shape[1]), "duplicate_ids": duplicate_ids}


def run() -> pd.DataFrame:
    """Entry point used both standalone and by the Prefect flow."""
    download_if_missing()
    df = load_raw_data()
    validate_schema(df)
    logger.info("First 3 rows:\n%s", df.head(3).to_string())
    return df


if __name__ == "__main__":
    setup_standalone_logging()
    run()
