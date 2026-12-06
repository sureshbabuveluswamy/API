"""
FeatureImportance.py  --  Step 1.4: EDA (feature importance with ML models)
===========================================================================
Which factors drive churn? Two tree-based classifiers are trained on the
encoded dataset to predict Churn, and their feature importances compared:

    - Decision Tree   (max_depth=6, easy to explain)
    - Random Forest   (200 trees, more stable importances)

80/20 stratified train/test split. Because only ~26.5% of customers
churn, accuracy alone is misleading, so precision, recall, F1 and
ROC-AUC are reported too.

Saves:
    output/dt_feature_importance.png
    output/rf_feature_importance.png
    output/feature_importance.csv

Runnable standalone:
    python tasks/FeatureImportance.py
"""

import os

import matplotlib.pyplot as plt
import pandas as pd
from sklearn.ensemble import RandomForestClassifier
from sklearn.metrics import accuracy_score, f1_score, precision_score, recall_score, roc_auc_score
from sklearn.model_selection import train_test_split
from sklearn.tree import DecisionTreeClassifier

import Encoding
from common import (
    ID_COLUMN, OUTPUT_DIR, RANDOM_STATE, TARGET,
    ensure_dirs, get_logger, save_figure, setup_standalone_logging,
)

logger = get_logger("FeatureImportance")

TOP_N = 15


def split_data(df: pd.DataFrame):
    """Features/target split followed by a stratified 80/20 train/test split."""
    X = df.drop(columns=[ID_COLUMN, TARGET])
    y = df[TARGET]
    return train_test_split(X, y, test_size=0.2, random_state=RANDOM_STATE, stratify=y)


def evaluate(model, X_test, y_test) -> dict:
    """Classification metrics on the held-out test set."""
    predictions = model.predict(X_test)
    probabilities = model.predict_proba(X_test)[:, 1]
    return {
        "accuracy": round(accuracy_score(y_test, predictions), 4),
        "precision": round(precision_score(y_test, predictions), 4),
        "recall": round(recall_score(y_test, predictions), 4),
        "f1": round(f1_score(y_test, predictions), 4),
        "roc_auc": round(roc_auc_score(y_test, probabilities), 4),
    }


def train_models(X_train, y_train) -> dict:
    """Fit both classifiers."""
    models = {
        "decision_tree": DecisionTreeClassifier(max_depth=6, random_state=RANDOM_STATE),
        "random_forest": RandomForestClassifier(n_estimators=200, max_depth=10, n_jobs=-1, random_state=RANDOM_STATE),
    }
    for model in models.values():
        model.fit(X_train, y_train)
    return models


def plot_importances(importances: pd.Series, title: str, filename: str) -> str:
    """Horizontal bar chart of the top-N feature importances."""
    top = importances.head(TOP_N).sort_values()
    fig, ax = plt.subplots(figsize=(9, 7))
    ax.barh(top.index, top.values, color="teal")
    ax.set_xlabel("Importance")
    ax.set_title(title)
    fig.tight_layout()
    return save_figure(fig, filename)


def run(df: pd.DataFrame = None) -> dict:
    """Entry point used both standalone and by the Prefect flow."""
    if df is None:
        df = Encoding.run()

    X_train, X_test, y_train, y_test = split_data(df)
    logger.info("Train: %d rows, test: %d rows, %d features", len(X_train), len(X_test), X_train.shape[1])

    models = train_models(X_train, y_train)
    metrics, importances = {}, {}
    for name, model in models.items():
        metrics[name] = evaluate(model, X_test, y_test)
        importances[name] = pd.Series(model.feature_importances_, index=X_train.columns).sort_values(ascending=False)
        logger.info("%s test metrics: %s", name, metrics[name])
        logger.info("%s top %d features:\n%s", name, TOP_N, importances[name].head(TOP_N).round(4).to_string())

    logger.info("Saved %s", plot_importances(importances["decision_tree"], "Decision Tree - feature importance", "dt_feature_importance.png"))
    logger.info("Saved %s", plot_importances(importances["random_forest"], "Random Forest - feature importance", "rf_feature_importance.png"))

    table = pd.DataFrame(importances).sort_values("random_forest", ascending=False)
    ensure_dirs()
    csv_path = os.path.join(OUTPUT_DIR, "feature_importance.csv")
    table.round(4).to_csv(csv_path, index_label="feature")
    logger.info("Saved %s", csv_path)

    return {
        "metrics": metrics,
        "top_features": {name: imp.head(5).round(4).to_dict() for name, imp in importances.items()},
        "importance_table": table,
    }


if __name__ == "__main__":
    setup_standalone_logging()
    run()
