"""
Binning.py  --  Step 1.4: EDA (binning)
=======================================
Turns continuous columns into groups, three ways:

    - Equal-width ("distance") binning   pd.cut  -> tenure_bin_width
      every bin spans the same number of months, so counts are uneven
    - Equal-frequency ("depth") binning  pd.qcut -> tenure_bin_freq
      every bin holds roughly the same number of customers
    - Business-defined bins                       -> tenure_group
      0-1 yr / 1-2 yrs / 2-4 yrs / 4-6 yrs, the way a retention team talks
    - MonthlyCharges in 3 equal-frequency bands   -> charges_band (Low/Medium/High)

For each binning, the churn rate per bin is logged -- this is where the
"new customers churn most" story first shows up. tenure_group and
charges_band are also tested against Churn in ChiSquareTest.py.

The bin columns stay pandas ordered Categoricals (not strings), so they
are always listed in numeric order: "(6.0, 20.0]" before "(20.0, 40.0]".

Runnable standalone:
    python tasks/Binning.py
"""

import pandas as pd

import Imputation
from common import churn_flag, get_logger, setup_standalone_logging

logger = get_logger("Binning")

N_BINS = 5
TENURE_GROUP_EDGES = [-1, 12, 24, 48, 72]
TENURE_GROUP_LABELS = ["0-1 yr", "1-2 yrs", "2-4 yrs", "4-6 yrs"]
CHARGES_BAND_LABELS = ["Low", "Medium", "High"]


def churn_by_bin(df: pd.DataFrame, bin_column: str) -> pd.DataFrame:
    """Customer count and churn rate (%) for each bin."""
    grouped = df.assign(_churn=churn_flag(df)).groupby(bin_column, observed=True)["_churn"]
    return pd.DataFrame({"customers": grouped.size(), "churn_rate_%": (grouped.mean() * 100).round(1)})


def equal_width_binning(df: pd.DataFrame, column: str = "tenure", bins: int = N_BINS) -> pd.Series:
    """Equal-width bins: same range per bin."""
    return pd.cut(df[column], bins=bins).rename(f"{column}_bin_width")


def equal_frequency_binning(df: pd.DataFrame, column: str = "tenure", bins: int = N_BINS) -> pd.Series:
    """Equal-frequency bins: about the same number of rows per bin."""
    return pd.qcut(df[column], q=bins, duplicates="drop").rename(f"{column}_bin_freq")


def tenure_groups(df: pd.DataFrame) -> pd.Series:
    """Business-defined tenure groups in years."""
    return pd.cut(df["tenure"], bins=TENURE_GROUP_EDGES, labels=TENURE_GROUP_LABELS).rename("tenure_group")


def charges_bands(df: pd.DataFrame) -> pd.Series:
    """MonthlyCharges split into Low / Medium / High thirds."""
    return pd.qcut(df["MonthlyCharges"], q=3, labels=CHARGES_BAND_LABELS).rename("charges_band")


def run(df: pd.DataFrame = None) -> pd.DataFrame:
    """Entry point used both standalone and by the Prefect flow."""
    if df is None:
        df = Imputation.run()

    binned = pd.concat(
        [df, equal_width_binning(df), equal_frequency_binning(df), tenure_groups(df), charges_bands(df)],
        axis=1,
    )
    for column, title in [
        ("tenure_bin_width", "Equal-width bins of tenure"),
        ("tenure_bin_freq", "Equal-frequency bins of tenure"),
        ("tenure_group", "Business tenure groups"),
        ("charges_band", "MonthlyCharges bands"),
    ]:
        logger.info("%s:\n%s", title, churn_by_bin(binned, column).to_string())
    return binned


if __name__ == "__main__":
    setup_standalone_logging()
    run()
