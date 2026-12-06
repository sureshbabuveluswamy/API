"""
Encoding.py  --  Step 1.4: EDA / Model prep (categorical encoding)
==================================================================
Models need numbers, not strings. Three encodings are used, each where
it fits the meaning of the column:

    - Binary encoding  (Yes/No -> 1/0)
        Partner, Dependents, PhoneService, PaperlessBilling, Churn,
        gender (Male=1, Female=0)
    - Ordinal / label encoding (natural order is kept)
        Contract: Month-to-month=0 < One year=1 < Two year=2
    - One-hot encoding (no natural order)
        MultipleLines, InternetService, OnlineSecurity, OnlineBackup,
        DeviceProtection, TechSupport, StreamingTV, StreamingMovies,
        PaymentMethod

The result is a fully numeric, model-ready table saved to
data/processed/telco_encoded.csv. It feeds CorrelationCoefficient.py and
FeatureImportance.py.

Runnable standalone:
    python tasks/Encoding.py
"""

import pandas as pd

import Imputation
from common import ID_COLUMN, get_logger, save_processed, setup_standalone_logging

logger = get_logger("Encoding")

BINARY_YES_NO = ["Partner", "Dependents", "PhoneService", "PaperlessBilling", "Churn"]
ORDINAL_MAPPINGS = {"Contract": {"Month-to-month": 0, "One year": 1, "Two year": 2}}
ONE_HOT = [
    "MultipleLines", "InternetService", "OnlineSecurity", "OnlineBackup",
    "DeviceProtection", "TechSupport", "StreamingTV", "StreamingMovies", "PaymentMethod",
]


def binary_encode(df: pd.DataFrame) -> pd.DataFrame:
    """Yes/No columns -> 1/0, gender -> gender_Male (1 = Male)."""
    df = df.copy()
    for col in BINARY_YES_NO:
        df[col] = df[col].map({"Yes": 1, "No": 0}).astype(int)
    df["gender_Male"] = (df.pop("gender") == "Male").astype(int)
    logger.info("Binary encoded %s and gender -> gender_Male", BINARY_YES_NO)
    return df


def ordinal_encode(df: pd.DataFrame) -> pd.DataFrame:
    """Label-encode ordered categories with an explicit order (not alphabetical)."""
    df = df.copy()
    for col, mapping in ORDINAL_MAPPINGS.items():
        unknown = set(df[col].unique()) - set(mapping)
        if unknown:
            raise ValueError(f"Unexpected {col} values: {unknown}")
        df[col] = df[col].map(mapping).astype(int)
        logger.info("Ordinal encoded '%s' using %s", col, mapping)
    return df


def one_hot_encode(df: pd.DataFrame) -> pd.DataFrame:
    """One 0/1 column per category for nominal columns."""
    before = df.shape[1]
    encoded = pd.get_dummies(df, columns=ONE_HOT, dtype=int)
    logger.info("One-hot encoded %d columns -> %d new columns", len(ONE_HOT), encoded.shape[1] - before + len(ONE_HOT))
    return encoded


def run(df: pd.DataFrame = None) -> pd.DataFrame:
    """Entry point used both standalone and by the Prefect flow."""
    if df is None:
        df = Imputation.run()

    encoded = one_hot_encode(ordinal_encode(binary_encode(df)))
    feature_count = encoded.shape[1] - 2  # minus customerID and Churn
    logger.info("Encoded dataset: %d rows x %d columns (%d model features)",
                encoded.shape[0], encoded.shape[1], feature_count)
    logger.info("Sample:\n%s", encoded.drop(columns=[ID_COLUMN]).head(3).T.to_string())
    logger.info("Saved encoded dataset to %s", save_processed(encoded, "telco_encoded.csv"))
    return encoded


if __name__ == "__main__":
    setup_standalone_logging()
    run()
