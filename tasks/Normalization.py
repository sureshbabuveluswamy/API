"""
Normalization.py  --  Step 1.3: Pre-processing (feature scaling)
================================================================
tenure (0-72 months), MonthlyCharges (~18-119) and TotalCharges (~18-8,700)
are on very different scales. Two common rescalings are applied and kept
side by side so they can be compared:

    - Min-Max normalization -> <column>_minmax in [0, 1]
    - Z-score standardization -> <column>_zscore (mean 0, std 1)

The original columns are kept unchanged for the plots and the tree
models, which do not need scaling. A before/after histogram is saved to
output/normalization_before_after.png.

Runnable standalone:
    python tasks/Normalization.py
"""

import matplotlib.pyplot as plt
import pandas as pd
from sklearn.preprocessing import MinMaxScaler, StandardScaler

import Imputation
from common import NUMERIC_COLUMNS, get_logger, save_figure, save_processed, setup_standalone_logging

logger = get_logger("Normalization")


def min_max_normalize(df: pd.DataFrame, columns=NUMERIC_COLUMNS) -> pd.DataFrame:
    """Add <column>_minmax columns scaled to [0, 1]."""
    df = df.copy()
    scaled = MinMaxScaler().fit_transform(df[columns])
    for i, col in enumerate(columns):
        df[f"{col}_minmax"] = scaled[:, i]
    return df


def z_score_standardize(df: pd.DataFrame, columns=NUMERIC_COLUMNS) -> pd.DataFrame:
    """Add <column>_zscore columns with mean 0 and standard deviation 1."""
    df = df.copy()
    scaled = StandardScaler().fit_transform(df[columns])
    for i, col in enumerate(columns):
        df[f"{col}_zscore"] = scaled[:, i]
    return df


def comparison_table(df: pd.DataFrame, columns=NUMERIC_COLUMNS) -> pd.DataFrame:
    """min / max / mean / std of each column before and after scaling."""
    rows = []
    for col in columns:
        for variant in (col, f"{col}_minmax", f"{col}_zscore"):
            s = df[variant]
            rows.append({"column": variant, "min": s.min(), "max": s.max(), "mean": s.mean(), "std": s.std()})
    return pd.DataFrame(rows).round(3)


def plot_before_after(df: pd.DataFrame, columns=NUMERIC_COLUMNS) -> str:
    """Histograms: original vs Min-Max scaled, one row per column."""
    fig, axes = plt.subplots(len(columns), 2, figsize=(10, 3 * len(columns)))
    for i, col in enumerate(columns):
        axes[i, 0].hist(df[col], bins=30, color="steelblue")
        axes[i, 0].set_title(f"{col} (original)")
        axes[i, 1].hist(df[f"{col}_minmax"], bins=30, color="darkorange")
        axes[i, 1].set_title(f"{col} (Min-Max normalized)")
    fig.suptitle("Normalization: before vs after")
    fig.tight_layout()
    return save_figure(fig, "normalization_before_after.png")


def run(df: pd.DataFrame = None) -> pd.DataFrame:
    """Entry point used both standalone and by the Prefect flow."""
    if df is None:
        df = Imputation.run()

    scaled = z_score_standardize(min_max_normalize(df))
    logger.info("Scaling comparison:\n%s", comparison_table(scaled).to_string(index=False))
    logger.info("Saved %s", plot_before_after(scaled))
    logger.info("Saved normalized dataset to %s", save_processed(scaled, "telco_normalized.csv"))
    return scaled


if __name__ == "__main__":
    setup_standalone_logging()
    run()
