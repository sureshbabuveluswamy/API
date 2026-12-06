"""
common.py  --  Shared settings and helpers for every task script
=================================================================
Keeps paths, column names and logging in ONE place so each task script
can stay focused on its own analysis step.

Logging: every task script logs through a logger under the "telco"
namespace (e.g. "telco.BasicStats"). The Prefect flow sets
PREFECT_LOGGING_EXTRA_LOGGERS=telco, which makes Prefect forward these
log lines to the Prefect UI / Cloud dashboard. The same lines are
printed to the console when a script is run on its own.
"""

import logging
import os

import matplotlib

matplotlib.use("Agg")  # headless backend: scripts must run inside Prefect without a display
import matplotlib.pyplot as plt  # noqa: E402
import pandas as pd  # noqa: E402
from dotenv import load_dotenv  # noqa: E402

PROJECT_ROOT = os.path.abspath(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
load_dotenv(os.path.join(PROJECT_ROOT, ".env"))

# --- Paths -------------------------------------------------------------------
DATA_DIR = os.path.join(PROJECT_ROOT, "data")
PROCESSED_DIR = os.path.join(DATA_DIR, "processed")
OUTPUT_DIR = os.path.join(PROJECT_ROOT, "output")

_data_file = os.getenv("DATA_FILE") or "Telco-Customer-Churn.csv"
RAW_DATA_PATH = _data_file if os.path.isabs(_data_file) else os.path.join(DATA_DIR, _data_file)
DATA_URL = os.getenv("DATA_URL", "").strip()

# --- Dataset schema (IBM / Kaggle "Telco Customer Churn") ----------------------
ID_COLUMN = "customerID"
TARGET = "Churn"
POSITIVE_CLASS = "Yes"

NUMERIC_COLUMNS = ["tenure", "MonthlyCharges", "TotalCharges"]
CATEGORICAL_COLUMNS = [
    "gender", "SeniorCitizen", "Partner", "Dependents",
    "PhoneService", "MultipleLines", "InternetService",
    "OnlineSecurity", "OnlineBackup", "DeviceProtection", "TechSupport",
    "StreamingTV", "StreamingMovies",
    "Contract", "PaperlessBilling", "PaymentMethod",
]
EXPECTED_COLUMNS = [ID_COLUMN] + CATEGORICAL_COLUMNS + NUMERIC_COLUMNS + [TARGET]

MIN_ROWS = 1000        # "sufficient records" guard used by DataIngestion
RANDOM_STATE = 42      # reproducible train/test split and models
ALPHA = 0.05           # significance level for statistical tests

# --- Logging ---------------------------------------------------------------------
LOGGER_NAMESPACE = "telco"
# INFO must be set explicitly: Prefect leaves extra loggers at the root level
# (WARNING), which would silently drop every task's INFO log line.
logging.getLogger(LOGGER_NAMESPACE).setLevel(logging.INFO)


def get_logger(name: str) -> logging.Logger:
    """Return a logger in the shared "telco" namespace, e.g. telco.BasicStats."""
    return logging.getLogger(f"{LOGGER_NAMESPACE}.{name}")


def setup_standalone_logging() -> None:
    """Console logging for running ONE task script by hand (Prefect handles it otherwise)."""
    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s: %(message)s")


# --- Small helpers -----------------------------------------------------------------
def ensure_dirs() -> None:
    """Create the processed-data and plot output folders if they do not exist."""
    for path in (PROCESSED_DIR, OUTPUT_DIR):
        os.makedirs(path, exist_ok=True)


def is_text_column(series: pd.Series) -> bool:
    """
    True for string/categorical columns.

    Works on both pandas 2 (strings are dtype `object`) and pandas 3
    (strings are dtype `str`), unlike select_dtypes(include="object").
    """
    return not (pd.api.types.is_numeric_dtype(series) or pd.api.types.is_bool_dtype(series))


def churn_flag(df: pd.DataFrame) -> pd.Series:
    """Churn as 1/0 whether the column is still "Yes"/"No" or already encoded."""
    if is_text_column(df[TARGET]):
        return (df[TARGET] == POSITIVE_CLASS).astype(int)
    return df[TARGET].astype(int)


def save_figure(fig, filename: str) -> str:
    """Save a Matplotlib figure into output/ and close it (keeps memory flat across scheduled runs)."""
    ensure_dirs()
    path = os.path.join(OUTPUT_DIR, filename)
    fig.savefig(path, dpi=110, bbox_inches="tight")
    plt.close(fig)
    return path


def save_processed(df: pd.DataFrame, filename: str) -> str:
    """Write an intermediate dataset to data/processed/ so each stage can be inspected."""
    ensure_dirs()
    path = os.path.join(PROCESSED_DIR, filename)
    df.to_csv(path, index=False)
    return path
