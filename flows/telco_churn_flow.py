"""
telco_churn_flow.py  --  Step 1.5: DataOps (Prefect flow, every 2 minutes)
==========================================================================
Wraps the task scripts in tasks/ as Prefect @task units and chains them
inside one @flow. Each step receives the previous step's DataFrame, so
the whole pipeline works on the same cleaned data:

    1  data-ingestion        raw CSV  (DataIngestion.py)
    2  basic-stats           summary stats, dtypes, missing values      (raw)
    3  imputation            text->numeric + median imputation          (raw   -> clean)
    4  normalization         Min-Max + Z-score                          (clean)
    5  binning               tenure / charges bins                      (clean -> binned)
    6  encoding              binary / ordinal / one-hot                 (clean -> encoded)
    7  chi-square-test       categorical vs Churn                       (binned)
    8  correlation-matrix    Pearson / Spearman + correlation with Churn (encoded)
    9  pearson-correlation   pairwise r + point-biserial                (clean)
    10 visualization         univariate + bivariate charts              (binned)
    11 feature-importance    Decision Tree + Random Forest              (encoded)
    12 publish-summary       Prefect artifacts shown on the dashboard

Every task's log lines go to the Prefect UI / Cloud dashboard: the
flow's own logger via get_run_logger(), and the task scripts' "telco.*"
loggers via PREFECT_LOGGING_EXTRA_LOGGERS=telco (set below).

Run once (good for testing):
    python flows/telco_churn_flow.py --once

Serve on a schedule (every SCHEDULE_INTERVAL_SECONDS, default 120 = 2 min).
Keep this process running; each run appears on the Prefect Cloud dashboard:
    python flows/telco_churn_flow.py
"""

import argparse
import os
import sys

PROJECT_ROOT = os.path.abspath(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
sys.path.insert(0, os.path.join(PROJECT_ROOT, "tasks"))

# .env must be loaded BEFORE Prefect is imported, so PREFECT_API_URL /
# PREFECT_API_KEY / PREFECT_LOGGING_EXTRA_LOGGERS from .env take effect.
from dotenv import load_dotenv  # noqa: E402

load_dotenv(os.path.join(PROJECT_ROOT, ".env"))
os.environ.setdefault("PREFECT_LOGGING_EXTRA_LOGGERS", "telco")

from prefect import flow, get_run_logger, task  # noqa: E402
from prefect.artifacts import create_markdown_artifact, create_table_artifact  # noqa: E402
from prefect.cache_policies import NO_CACHE  # noqa: E402

import BasicStats  # noqa: E402
import Binning  # noqa: E402
import ChiSquareTest  # noqa: E402
import CorrelationCoefficient  # noqa: E402
import DataIngestion  # noqa: E402
import Encoding  # noqa: E402
import FeatureImportance  # noqa: E402
import Imputation  # noqa: E402
import Normalization  # noqa: E402
import PearsonCorrelation  # noqa: E402
import Visualization  # noqa: E402

FLOW_NAME = os.getenv("PREFECT_FLOW_NAME", "telco-churn-pipeline")
DEPLOYMENT_NAME = os.getenv("PREFECT_DEPLOYMENT_NAME", "telco-churn-every-2-min")
SCHEDULE_SECONDS = int(os.getenv("SCHEDULE_INTERVAL_SECONDS", "120"))
TAGS = ["telco-churn", "dataops", "assignment-1"]

# NO_CACHE: every scheduled run must really recompute (and log) every step,
# instead of Prefect reusing a cached result from an earlier run.
STEP = dict(cache_policy=NO_CACHE)


# --- Tasks ------------------------------------------------------------------------
@task(name="1-data-ingestion", retries=2, retry_delay_seconds=10, **STEP)
def ingest_data():
    """Load + validate the raw CSV. Retries cover a flaky download from DATA_URL."""
    df = DataIngestion.run()
    get_run_logger().info("Ingested %d rows x %d columns", *df.shape)
    return df


@task(name="2-basic-stats", **STEP)
def basic_stats(raw):
    stats = BasicStats.run(raw)
    get_run_logger().info("Missing values found (NaN + blanks): %d -> %s", stats["missing_total"], stats["missing_by_column"])
    return stats


@task(name="3-imputation", **STEP)
def impute_missing(raw):
    clean = Imputation.run(raw)
    get_run_logger().info("Clean dataset: %d rows, %d missing values left", len(clean), int(clean.isna().sum().sum()))
    return clean


@task(name="4-normalization", **STEP)
def normalize(clean):
    scaled = Normalization.run(clean)
    get_run_logger().info("Added %d scaled columns", scaled.shape[1] - clean.shape[1])
    return scaled


@task(name="5-binning", **STEP)
def bin_features(clean):
    binned = Binning.run(clean)
    get_run_logger().info("Added bin columns: %s", [c for c in binned.columns if c not in clean.columns])
    return binned


@task(name="6-encoding", **STEP)
def encode_features(clean):
    encoded = Encoding.run(clean)
    get_run_logger().info("Encoded dataset shape: %s", encoded.shape)
    return encoded


@task(name="7-chi-square-test", **STEP)
def chi_square(binned):
    results = ChiSquareTest.run(binned)
    top = results.iloc[0]
    get_run_logger().info("Strongest categorical association with Churn: %s (Cramér's V %.3f)", top["feature"], top["cramers_v"])
    return results


@task(name="8-correlation-matrix", **STEP)
def correlation_matrix(encoded):
    result = CorrelationCoefficient.run(encoded)
    get_run_logger().info("Top churn drivers by correlation: %s", list(result["top_positive"]))
    return result


@task(name="9-pearson-correlation", **STEP)
def pearson(clean):
    results = PearsonCorrelation.run(clean)
    get_run_logger().info("Computed %d pairwise correlations", len(results))
    return results


@task(name="10-visualization", **STEP)
def visualize(binned):
    plots = Visualization.run(binned)
    get_run_logger().info("Saved %d univariate + %d bivariate charts to %s",
                          len(plots["univariate"]), len(plots["bivariate"]), plots["output_dir"])
    return plots


@task(name="11-feature-importance", **STEP)
def feature_importance(encoded):
    result = FeatureImportance.run(encoded)
    rf = result["metrics"]["random_forest"]
    get_run_logger().info("Random Forest accuracy %.3f, ROC-AUC %.3f", rf["accuracy"], rf["roc_auc"])
    return result


@task(name="12-publish-summary", **STEP)
def publish_summary(stats, chi, pearson_results, fi):
    """
    Publish the run's key results as Prefect artifacts. They appear on the
    flow run page (Artifacts tab) of the Prefect Cloud dashboard and can be
    fetched through the API (/artifacts/filter).
    """
    rf, dt = fi["metrics"]["random_forest"], fi["metrics"]["decision_tree"]
    tenure_total = next(r for r in pearson_results if {r["variable_1"], r["variable_2"]} == {"tenure", "TotalCharges"})
    significant = chi[chi["significant"]]
    top_rf = ", ".join(fi["top_features"]["random_forest"])
    missing_detail = ", ".join(f"{col}: {n}" for col, n in stats["missing_by_column"].items())

    markdown = f"""# Telco Customer Churn - pipeline run summary

| Item | Result |
|---|---|
| Rows ingested | {stats['rows']:,} |
| Columns | {stats['columns']} |
| Missing values found (NaN + blank strings) | {stats['missing_total']} ({missing_detail or 'none'}) - imputed with the median |
| Numeric columns stored as text | {', '.join(stats['numeric_stored_as_text']) or 'none'} |
| Churn rate | {stats['churn_rate']:.2%} |
| Strongest categorical link with Churn (chi-square) | {chi.iloc[0]['feature']} (Cramér's V {chi.iloc[0]['cramers_v']:.3f}) |
| Features significantly associated with Churn | {len(significant)} of {len(chi)} |
| Pearson r (tenure, TotalCharges) | {tenure_total['r']:.3f} ({tenure_total['interpretation']}) |
| Decision Tree accuracy / ROC-AUC | {dt['accuracy']:.3f} / {dt['roc_auc']:.3f} |
| Random Forest accuracy / ROC-AUC | {rf['accuracy']:.3f} / {rf['roc_auc']:.3f} |
| Random Forest top 5 features | {top_rf} |
"""
    create_markdown_artifact(key="telco-churn-run-summary", markdown=markdown,
                             description="Key results of this pipeline run")

    importance_rows = [
        {"feature": name, "decision_tree": round(float(row["decision_tree"]), 4),
         "random_forest": round(float(row["random_forest"]), 4)}
        for name, row in fi["importance_table"].head(15).iterrows()
    ]
    create_table_artifact(key="telco-churn-feature-importance", table=importance_rows,
                          description="Top 15 features by Random Forest importance")

    chi_rows = [
        {"feature": r["feature"], "chi2": float(r["chi2"]), "p_value": float(f"{r['p_value']:.3g}"),
         "cramers_v": float(r["cramers_v"]), "significant": bool(r["significant"])}
        for _, r in chi.iterrows()
    ]
    create_table_artifact(key="telco-churn-chi-square", table=chi_rows,
                          description="Chi-square test of each categorical feature vs Churn")

    get_run_logger().info("Published 3 artifacts: run summary, feature importance, chi-square results")
    return {"rows": stats["rows"], "churn_rate": stats["churn_rate"], "rf_accuracy": rf["accuracy"], "rf_roc_auc": rf["roc_auc"]}


# --- Flow -------------------------------------------------------------------------
@flow(name=FLOW_NAME, description="Telco customer churn DataOps pipeline: ingestion -> pre-processing -> EDA -> feature importance")
def telco_churn_pipeline():
    logger = get_run_logger()
    logger.info("Starting Telco churn DataOps pipeline")

    raw = ingest_data()
    stats = basic_stats(raw)
    clean = impute_missing(raw)
    normalize(clean)
    binned = bin_features(clean)
    encoded = encode_features(clean)
    chi = chi_square(binned)
    correlation_matrix(encoded)
    pearson_results = pearson(clean)
    visualize(binned)
    fi = feature_importance(encoded)
    summary = publish_summary(stats, chi, pearson_results, fi)

    logger.info("Pipeline complete: %s", summary)
    return summary


def main():
    parser = argparse.ArgumentParser(description="Run or serve the Telco churn DataOps pipeline")
    parser.add_argument("--once", action="store_true", help="run the flow once and exit (no schedule)")
    args = parser.parse_args()

    if args.once:
        telco_churn_pipeline()
    else:
        # Creates/updates the deployment and keeps polling for its scheduled runs.
        telco_churn_pipeline.serve(
            name=DEPLOYMENT_NAME,
            interval=SCHEDULE_SECONDS,
            tags=TAGS,
            description=f"Runs the Telco churn pipeline every {SCHEDULE_SECONDS} seconds",
        )


if __name__ == "__main__":
    main()
