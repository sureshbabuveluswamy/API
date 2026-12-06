"""
ChiSquareTest.py  --  Step 1.4: EDA (categorical vs categorical)
================================================================
Chi-square test of independence between every categorical feature and
Churn (plus the binned tenure_group and charges_band from Binning.py):

    H0: the feature and Churn are independent
    H1: they are associated            (reject H0 when p < 0.05)

The p-value only says whether an association exists. Cramér's V
(0 = none, 1 = perfect) says how strong it is, so features are ranked
by Cramér's V. A bar chart is saved to output/chi_square_cramers_v.png.

Runnable standalone:
    python tasks/ChiSquareTest.py
"""

import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
from scipy import stats

import Binning
from common import ALPHA, CATEGORICAL_COLUMNS, TARGET, get_logger, save_figure, setup_standalone_logging

logger = get_logger("ChiSquareTest")

EXTRA_BINNED_COLUMNS = ["tenure_group", "charges_band"]


def cramers_v(chi2: float, n: int, shape: tuple) -> float:
    """Effect size for a chi-square test on an r x c table."""
    return float(np.sqrt(chi2 / (n * (min(shape) - 1))))


def chi_square_test(df: pd.DataFrame, feature: str, target: str = TARGET) -> dict:
    """Run one chi-square test of independence: feature vs target."""
    contingency = pd.crosstab(df[feature], df[target])
    chi2, p_value, dof, _ = stats.chi2_contingency(contingency)
    return {
        "feature": feature,
        "chi2": round(float(chi2), 2),
        "dof": int(dof),
        "p_value": float(p_value),
        "cramers_v": round(cramers_v(chi2, int(contingency.to_numpy().sum()), contingency.shape), 3),
        "significant": bool(p_value < ALPHA),
    }


def run_all_tests(df: pd.DataFrame) -> pd.DataFrame:
    """Test every categorical feature against Churn, strongest association first."""
    features = CATEGORICAL_COLUMNS + [c for c in EXTRA_BINNED_COLUMNS if c in df.columns]
    results = pd.DataFrame([chi_square_test(df, f) for f in features])
    return results.sort_values("cramers_v", ascending=False).reset_index(drop=True)


def plot_cramers_v(results: pd.DataFrame) -> str:
    """Horizontal bar chart of Cramér's V; grey bars are not significant."""
    ordered = results.sort_values("cramers_v")
    colors = ["teal" if sig else "lightgrey" for sig in ordered["significant"]]
    fig, ax = plt.subplots(figsize=(8, 7))
    ax.barh(ordered["feature"], ordered["cramers_v"], color=colors)
    ax.set_xlabel("Cramér's V (strength of association with Churn)")
    ax.set_title(f"Chi-square test vs Churn (grey = not significant at alpha={ALPHA})")
    fig.tight_layout()
    return save_figure(fig, "chi_square_cramers_v.png")


def run(df: pd.DataFrame = None) -> pd.DataFrame:
    """Entry point used both standalone and by the Prefect flow."""
    if df is None:
        df = Binning.run()

    results = run_all_tests(df)
    printable = results.assign(p_value=results["p_value"].map(lambda p: f"{p:.3g}"))
    logger.info("Chi-square tests vs %s (alpha=%.2f):\n%s", TARGET, ALPHA, printable.to_string(index=False))

    independent = results.loc[~results["significant"], "feature"].tolist()
    strongest = results.iloc[0]
    logger.info("Strongest association: %s (Cramér's V = %.3f, p = %.3g)",
                strongest["feature"], strongest["cramers_v"], strongest["p_value"])
    logger.info("Independent of Churn (fail to reject H0): %s", independent or "none")
    logger.info("Saved %s", plot_cramers_v(results))
    return results


if __name__ == "__main__":
    setup_standalone_logging()
    run()
