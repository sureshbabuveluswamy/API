"""
PearsonCorrelation.py  --  Step 1.4: EDA (pairwise correlation tests)
=====================================================================
Pairwise correlations with p-values, on the clean (imputed) dataset:

    - numeric vs numeric  : Pearson r for each pair of
                            tenure / MonthlyCharges / TotalCharges
    - numeric vs categorical (binary): point-biserial r between each
                            numeric column and Churn (Yes=1, No=0)

Each result gets a plain-English strength label, e.g.
"tenure vs TotalCharges: r = 0.83 (strong positive)".

Runnable standalone:
    python tasks/PearsonCorrelation.py
"""

from itertools import combinations

import pandas as pd
from scipy import stats

import Imputation
from common import ALPHA, NUMERIC_COLUMNS, TARGET, churn_flag, get_logger, setup_standalone_logging

logger = get_logger("PearsonCorrelation")


def interpret(r: float) -> str:
    """Plain-English strength + direction of a correlation coefficient."""
    magnitude = abs(r)
    if magnitude < 0.1:
        strength = "negligible"
    elif magnitude < 0.3:
        strength = "weak"
    elif magnitude < 0.5:
        strength = "moderate"
    elif magnitude < 0.7:
        strength = "moderately strong"
    else:
        strength = "strong"
    return f"{strength} {'positive' if r >= 0 else 'negative'}"


def _result(kind: str, a: str, b: str, r: float, p: float) -> dict:
    return {
        "type": kind, "variable_1": a, "variable_2": b,
        "r": round(float(r), 4), "p_value": float(p),
        "significant": bool(p < ALPHA), "interpretation": interpret(r),
    }


def numeric_pairs(df: pd.DataFrame, columns=NUMERIC_COLUMNS) -> list:
    """Pearson r + p-value for every pair of numeric columns."""
    return [_result("pearson", a, b, *stats.pearsonr(df[a], df[b])) for a, b in combinations(columns, 2)]


def numeric_vs_churn(df: pd.DataFrame, columns=NUMERIC_COLUMNS) -> list:
    """Point-biserial r between each numeric column and binary Churn."""
    churn = churn_flag(df)
    return [_result("point-biserial", col, TARGET, *stats.pointbiserialr(churn, df[col])) for col in columns]


def run(df: pd.DataFrame = None) -> list:
    """Entry point used both standalone and by the Prefect flow."""
    if df is None:
        df = Imputation.run()

    results = numeric_pairs(df) + numeric_vs_churn(df)
    for res in results:
        logger.info("%-15s %s vs %s: r = %.4f, p %s -> %s%s",
                    res["type"], res["variable_1"], res["variable_2"], res["r"], format_p(res["p_value"]),
                    res["interpretation"], "" if res["significant"] else " (not significant)")
    return results


def format_p(p: float) -> str:
    """p-values this small underflow to 0.0 in floating point; show them as a bound."""
    return "< 1e-300" if p == 0 else f"= {p:.3g}"


if __name__ == "__main__":
    setup_standalone_logging()
    run()
