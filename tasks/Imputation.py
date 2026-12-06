"""
Imputation.py  --  Step 1.3: Pre-processing (fix types + impute missing numerics)
=================================================================================
Turns the raw data into a clean, typed dataset:

    1. Convert numeric columns that were read as text (TotalCharges) to
       real numbers -- blank strings become NaN.
    2. Impute missing values in every numeric column with scikit-learn's
       SimpleImputer (median by default; set IMPUTE_STRATEGY=mean in .env
       to compare). The median is used because TotalCharges is strongly
       right-skewed, so the mean would be pulled up by long-tenure customers.

The output is saved to data/processed/telco_clean.csv and passed on to
the rest of the pipeline.

Runnable standalone:
    python tasks/Imputation.py
"""

import os

import numpy as np
import pandas as pd
from sklearn.impute import SimpleImputer

import DataIngestion
from common import (
    ID_COLUMN, NUMERIC_COLUMNS, get_logger, is_text_column,
    save_processed, setup_standalone_logging,
)

logger = get_logger("Imputation")

IMPUTE_STRATEGY = os.getenv("IMPUTE_STRATEGY", "median").strip().lower() or "median"


def convert_numeric_columns(df: pd.DataFrame, columns=NUMERIC_COLUMNS) -> pd.DataFrame:
    """Convert numeric columns stored as text to floats; blank strings become NaN."""
    df = df.copy()
    for col in columns:
        if is_text_column(df[col]):
            cleaned = df[col].astype(str).str.strip().replace("", np.nan)
            df[col] = pd.to_numeric(cleaned, errors="coerce")
            logger.info("Converted '%s' from text to %s (%d values could not be parsed -> NaN)",
                        col, df[col].dtype, int(df[col].isna().sum()))
    return df


def impute_numeric(df: pd.DataFrame, columns=NUMERIC_COLUMNS, strategy: str = IMPUTE_STRATEGY) -> tuple:
    """
    Fill missing numeric values with SimpleImputer.

    Returns:
        (imputed DataFrame, report DataFrame: missing before/after + fill value per column)
    """
    df = df.copy()
    missing_before = df[columns].isna().sum()
    imputed_rows = df[df[columns].isna().any(axis=1)]

    imputer = SimpleImputer(strategy=strategy)
    df[columns] = imputer.fit_transform(df[columns])

    report = pd.DataFrame({
        "missing_before": missing_before,
        "fill_value": pd.Series(imputer.statistics_, index=columns).round(2),
        "missing_after": df[columns].isna().sum(),
    })
    logger.info("Imputation (strategy=%s):\n%s", strategy, report.to_string())

    if not imputed_rows.empty:
        logger.info("Imputed rows (before):\n%s",
                    imputed_rows[[ID_COLUMN] + columns].to_string(index=False))
        if (imputed_rows["tenure"] == 0).all():
            logger.info(
                "Observation: every imputed row has tenure = 0 (brand-new customers who "
                "have not been billed yet), so TotalCharges = 0 would also be a defensible "
                "domain-specific fill. The generic %s imputation is kept as the documented approach.",
                strategy,
            )
    return df, report


def run(df: pd.DataFrame = None) -> pd.DataFrame:
    """Entry point used both standalone and by the Prefect flow."""
    if df is None:
        df = DataIngestion.run()

    typed = convert_numeric_columns(df)
    clean, _ = impute_numeric(typed)

    remaining = int(clean.isna().sum().sum())
    logger.info("Missing values remaining after imputation: %d", remaining)
    path = save_processed(clean, "telco_clean.csv")
    logger.info("Saved clean dataset to %s", path)
    return clean


if __name__ == "__main__":
    setup_standalone_logging()
    run()
