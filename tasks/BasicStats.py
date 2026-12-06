"""
BasicStats.py  --  Step 1.3: Pre-processing (profiling)
=======================================================
The "is this data clean enough to use?" checkpoint. Reports:

    - summary statistics for numeric and categorical columns
    - data types of every column
    - missing values per column -- both real NaNs AND blank strings
      (" "), which pandas does not count as missing
    - numeric columns that were read as text because of those blanks
    - the class balance of the target column (Churn)

In this dataset TotalCharges looks numeric but is read as text: 11 rows
hold a blank string instead of a number. df.isnull() reports 0 missing
values, so this step checks for blanks explicitly.

Runnable standalone:
    python tasks/BasicStats.py
"""

import pandas as pd

import DataIngestion
from common import ID_COLUMN, TARGET, churn_flag, get_logger, is_text_column, setup_standalone_logging

logger = get_logger("BasicStats")


def summary_statistics(df: pd.DataFrame) -> tuple:
    """Return (numeric summary, categorical summary) tables."""
    numeric_cols = [c for c in df.columns if not is_text_column(df[c])]
    text_cols = [c for c in df.columns if is_text_column(df[c]) and c != ID_COLUMN]

    numeric_summary = df[numeric_cols].describe().T
    categorical_summary = pd.DataFrame({
        "unique": df[text_cols].nunique(),
        "most_frequent": df[text_cols].mode().iloc[0],
        "frequency": [df[c].value_counts().iloc[0] for c in text_cols],
    })

    logger.info("Summary statistics -- numeric columns:\n%s", numeric_summary.round(2).to_string())
    logger.info("Summary statistics -- categorical columns:\n%s", categorical_summary.to_string())
    return numeric_summary, categorical_summary


def data_types(df: pd.DataFrame) -> dict:
    """Return and log the dtype of every column."""
    dtypes = df.dtypes.astype(str).to_dict()
    logger.info("Data types:\n%s", df.dtypes.to_string())
    return dtypes


def missing_values_report(df: pd.DataFrame) -> pd.DataFrame:
    """
    Count missing values per column: NaN cells plus blank/whitespace-only strings.
    """
    nan_counts = df.isnull().sum()
    blank_counts = pd.Series(
        {c: int(df[c].astype(str).str.strip().eq("").sum()) if is_text_column(df[c]) else 0 for c in df.columns}
    )
    report = pd.DataFrame({"nan": nan_counts, "blank_strings": blank_counts})
    report["total_missing"] = report["nan"] + report["blank_strings"]
    report["missing_pct"] = (report["total_missing"] / len(df) * 100).round(3)

    logger.info("df.isnull().sum().sum() = %d (pandas' own count)", int(nan_counts.sum()))
    affected = report[report["total_missing"] > 0]
    if affected.empty:
        logger.info("No missing values found")
    else:
        logger.info("Missing values including blank strings:\n%s", affected.to_string())
    return report


def numeric_stored_as_text(df: pd.DataFrame, threshold: float = 0.95) -> list:
    """
    Find text columns whose non-blank values are almost all numbers --
    a sign that a few bad cells forced pandas to read the column as text.
    """
    suspects = []
    for col in df.columns:
        if col == ID_COLUMN or not is_text_column(df[col]):
            continue
        values = df[col].astype(str).str.strip()
        values = values[values != ""]
        if len(values) and pd.to_numeric(values, errors="coerce").notna().mean() >= threshold:
            suspects.append(col)
    if suspects:
        logger.warning("Numeric data stored as text (needs conversion + imputation): %s", suspects)
    return suspects


def target_distribution(df: pd.DataFrame) -> dict:
    """Class balance of the target column."""
    counts = df[TARGET].value_counts()
    churn_rate = float(churn_flag(df).mean())
    logger.info("Target '%s' distribution:\n%s", TARGET, counts.to_string())
    logger.info("Churn rate: %.2f%% (the classes are imbalanced, so accuracy alone is misleading)", churn_rate * 100)
    return {"counts": {str(k): int(v) for k, v in counts.items()}, "churn_rate": churn_rate}


def run(df: pd.DataFrame = None) -> dict:
    """Entry point used both standalone and by the Prefect flow."""
    if df is None:
        df = DataIngestion.run()

    logger.info("Dataset shape: %d rows x %d columns", df.shape[0], df.shape[1])
    summary_statistics(df)
    dtypes = data_types(df)
    missing = missing_values_report(df)
    suspects = numeric_stored_as_text(df)
    target = target_distribution(df)

    return {
        "rows": int(df.shape[0]),
        "columns": int(df.shape[1]),
        "dtypes": dtypes,
        "missing_total": int(missing["total_missing"].sum()),
        "missing_by_column": {k: int(v) for k, v in missing["total_missing"].items() if v > 0},
        "numeric_stored_as_text": suspects,
        "churn_rate": target["churn_rate"],
    }


if __name__ == "__main__":
    setup_standalone_logging()
    run()
