"""
Visualization.py  --  Step 1.4: EDA (univariate + bivariate charts)
===================================================================
Univariate (one variable at a time):
    uni_numeric_histograms.png     distribution of tenure, MonthlyCharges, TotalCharges
    uni_numeric_boxplots.png       spread and outliers of the same columns
    uni_categorical_counts.png     counts of Churn, Contract, InternetService, PaymentMethod

Bivariate (a feature against Churn, or two features together):
    bi_churn_rate_by_category.png  churn rate per Contract / InternetService /
                                   PaymentMethod / tenure_group
    bi_numeric_by_churn.png        tenure and MonthlyCharges, churned vs stayed
    bi_tenure_vs_totalcharges.png  scatter of tenure vs TotalCharges, coloured by Churn

All charts are written to output/ with a headless Matplotlib backend, so
the script runs inside a scheduled Prefect task with no display.

Runnable standalone:
    python tasks/Visualization.py
"""

import matplotlib.pyplot as plt
import pandas as pd
import seaborn as sns

import Binning
from common import NUMERIC_COLUMNS, OUTPUT_DIR, TARGET, churn_flag, get_logger, save_figure, setup_standalone_logging

logger = get_logger("Visualization")

CATEGORY_PLOTS = ["Contract", "InternetService", "PaymentMethod", "tenure_group"]
CHURN_PALETTE = {"No": "seagreen", "Yes": "firebrick"}


# --- Univariate ------------------------------------------------------------------
def numeric_histograms(df: pd.DataFrame) -> str:
    fig, axes = plt.subplots(1, len(NUMERIC_COLUMNS), figsize=(16, 4.5))
    for ax, col in zip(axes, NUMERIC_COLUMNS):
        sns.histplot(df[col], bins=30, kde=True, color="steelblue", ax=ax)
        ax.set_title(f"Distribution of {col}")
    fig.tight_layout()
    return save_figure(fig, "uni_numeric_histograms.png")


def numeric_boxplots(df: pd.DataFrame) -> str:
    fig, axes = plt.subplots(1, len(NUMERIC_COLUMNS), figsize=(16, 4.5))
    for ax, col in zip(axes, NUMERIC_COLUMNS):
        sns.boxplot(y=df[col], color="lightsteelblue", ax=ax)
        ax.set_title(f"Box plot of {col}")
    fig.tight_layout()
    return save_figure(fig, "uni_numeric_boxplots.png")


def categorical_counts(df: pd.DataFrame) -> str:
    columns = [TARGET, "Contract", "InternetService", "PaymentMethod"]
    fig, axes = plt.subplots(2, 2, figsize=(14, 9))
    for ax, col in zip(axes.flat, columns):
        order = df[col].value_counts().index
        sns.countplot(data=df, y=col, order=order, color="steelblue", ax=ax)
        ax.set_title(f"Customers by {col}")
        for container in ax.containers:
            ax.bar_label(container)
    fig.tight_layout()
    return save_figure(fig, "uni_categorical_counts.png")


# --- Bivariate ---------------------------------------------------------------------
def churn_rate_by_category(df: pd.DataFrame) -> str:
    data = df.assign(churn_rate=churn_flag(df) * 100)
    fig, axes = plt.subplots(2, 2, figsize=(14, 9))
    for ax, col in zip(axes.flat, CATEGORY_PLOTS):
        rates = data.groupby(col, observed=True)["churn_rate"].mean().sort_values(ascending=False)
        sns.barplot(x=rates.values, y=rates.index.astype(str), color="firebrick", ax=ax)
        ax.set_xlabel("Churn rate (%)")
        ax.set_ylabel(col)
        ax.set_title(f"Churn rate by {col}")
        ax.bar_label(ax.containers[0], fmt="%.1f%%")
    fig.tight_layout()
    return save_figure(fig, "bi_churn_rate_by_category.png")


def numeric_by_churn(df: pd.DataFrame) -> str:
    fig, axes = plt.subplots(1, 2, figsize=(13, 5))
    for ax, col in zip(axes, ["tenure", "MonthlyCharges"]):
        sns.boxplot(data=df, x=TARGET, y=col, hue=TARGET, palette=CHURN_PALETTE, legend=False, ax=ax)
        ax.set_title(f"{col} by Churn")
    fig.tight_layout()
    return save_figure(fig, "bi_numeric_by_churn.png")


def tenure_vs_totalcharges(df: pd.DataFrame) -> str:
    fig, ax = plt.subplots(figsize=(9, 6))
    sns.scatterplot(data=df, x="tenure", y="TotalCharges", hue=TARGET, palette=CHURN_PALETTE, alpha=0.5, s=15, ax=ax)
    ax.set_title("tenure vs TotalCharges (coloured by Churn)")
    fig.tight_layout()
    return save_figure(fig, "bi_tenure_vs_totalcharges.png")


def run(df: pd.DataFrame = None) -> dict:
    """Entry point used both standalone and by the Prefect flow."""
    if df is None:
        df = Binning.run()

    plots = {
        "univariate": [numeric_histograms(df), numeric_boxplots(df), categorical_counts(df)],
        "bivariate": [churn_rate_by_category(df), numeric_by_churn(df), tenure_vs_totalcharges(df)],
    }
    for kind, paths in plots.items():
        for path in paths:
            logger.info("Saved %s plot: %s", kind, path)
    return {"output_dir": OUTPUT_DIR, **plots}


if __name__ == "__main__":
    setup_standalone_logging()
    run()
