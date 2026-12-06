"""
CorrelationCoefficient.py  --  Step 1.4: EDA (correlation coefficients)
=======================================================================
Works on the encoded (all-numeric) dataset from Encoding.py:

    1. Pearson AND Spearman correlation matrices of the core numeric
       columns (+ SeniorCitizen, Contract and Churn), drawn as two
       heatmaps -> output/correlation_heatmap.png.
       Pearson measures linear relationships; Spearman uses ranks, so it
       also catches monotonic but non-linear ones.
    2. Correlation of EVERY encoded feature with Churn
       -> output/correlation_with_churn.png.
       Churn is 0/1, so this is the point-biserial correlation, i.e. the
       numeric-vs-categorical relationship.

Runnable standalone:
    python tasks/CorrelationCoefficient.py
"""

import matplotlib.pyplot as plt
import pandas as pd
import seaborn as sns

import Encoding
from common import ID_COLUMN, NUMERIC_COLUMNS, TARGET, get_logger, save_figure, setup_standalone_logging

logger = get_logger("CorrelationCoefficient")

MATRIX_COLUMNS = NUMERIC_COLUMNS + ["SeniorCitizen", "Contract", TARGET]
TOP_N = 10


def correlation_matrices(df: pd.DataFrame, columns=MATRIX_COLUMNS) -> tuple:
    """Return (pearson, spearman) correlation matrices."""
    pearson = df[columns].corr(method="pearson")
    spearman = df[columns].corr(method="spearman")
    logger.info("Pearson correlation matrix:\n%s", pearson.round(3).to_string())
    logger.info("Spearman correlation matrix:\n%s", spearman.round(3).to_string())
    return pearson, spearman


def plot_heatmaps(pearson: pd.DataFrame, spearman: pd.DataFrame) -> str:
    """Side-by-side Pearson and Spearman heatmaps."""
    fig, axes = plt.subplots(1, 2, figsize=(16, 6.5))
    for ax, matrix, title in [(axes[0], pearson, "Pearson"), (axes[1], spearman, "Spearman")]:
        sns.heatmap(matrix, annot=True, fmt=".2f", cmap="coolwarm", vmin=-1, vmax=1, square=True, ax=ax)
        ax.set_title(f"{title} correlation")
    fig.tight_layout()
    return save_figure(fig, "correlation_heatmap.png")


def correlation_with_target(df: pd.DataFrame) -> pd.Series:
    """Correlation of every encoded feature with Churn, sorted."""
    features = df.drop(columns=[ID_COLUMN])
    return features.corr()[TARGET].drop(TARGET).sort_values()


def plot_target_correlation(corr: pd.Series, top_n: int = TOP_N) -> str:
    """Bar chart of the strongest negative and positive correlations with Churn."""
    selected = pd.concat([corr.head(top_n), corr.tail(top_n)]).drop_duplicates()
    colors = ["firebrick" if v > 0 else "seagreen" for v in selected]
    fig, ax = plt.subplots(figsize=(9, 8))
    ax.barh(selected.index, selected.values, color=colors)
    ax.axvline(0, color="black", linewidth=0.8)
    ax.set_xlabel("Correlation with Churn (red = more churn, green = less churn)")
    ax.set_title("Encoded features vs Churn (point-biserial correlation)")
    fig.tight_layout()
    return save_figure(fig, "correlation_with_churn.png")


def run(df: pd.DataFrame = None) -> dict:
    """Entry point used both standalone and by the Prefect flow."""
    if df is None:
        df = Encoding.run()

    pearson, spearman = correlation_matrices(df)
    logger.info("Saved %s", plot_heatmaps(pearson, spearman))

    target_corr = correlation_with_target(df)
    logger.info("Top %d features that INCREASE churn:\n%s", TOP_N, target_corr.tail(TOP_N)[::-1].round(3).to_string())
    logger.info("Top %d features that DECREASE churn:\n%s", TOP_N, target_corr.head(TOP_N).round(3).to_string())
    logger.info("Saved %s", plot_target_correlation(target_corr))

    return {
        "pearson": pearson,
        "spearman": spearman,
        "top_positive": target_corr.tail(5)[::-1].round(3).to_dict(),
        "top_negative": target_corr.head(5).round(3).to_dict(),
    }


if __name__ == "__main__":
    setup_standalone_logging()
    run()
