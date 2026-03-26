"""Train a fraud classifier with SMOTE balancing and XGBoost."""

from __future__ import annotations

import json
import logging
from pathlib import Path
from typing import Any

import joblib
import numpy as np
import pandas as pd
from imblearn.over_sampling import SMOTE
from sklearn.metrics import classification_report, roc_auc_score
from sklearn.model_selection import train_test_split
from xgboost import XGBClassifier

from src.common.config import TrainingConfig
from src.common.logging import configure_logging


def _load_dataset(path: Path) -> tuple[pd.DataFrame, pd.Series]:
    """Load historical transaction CSV and split features/target.

    The script expects a `Class` target column where 1 indicates fraud.
    """
    frame = pd.read_csv(path)
    if "Class" not in frame.columns:
        raise ValueError("Dataset must include a 'Class' label column")

    y = frame["Class"].astype(int)
    X = frame.drop(columns=["Class"])

    # Keep only numeric columns for model compatibility.
    X = X.select_dtypes(include=[np.number]).fillna(0.0)
    return X, y


def train_model(data_path: Path, model_output: Path) -> dict[str, Any]:
    """Train and persist a fraud model artifact and metrics metadata."""
    X, y = _load_dataset(data_path)

    X_train, X_test, y_train, y_test = train_test_split(
        X,
        y,
        test_size=0.2,
        random_state=42,
        stratify=y,
    )

    smote = SMOTE(random_state=42)
    X_train_balanced, y_train_balanced = smote.fit_resample(X_train, y_train)

    model = XGBClassifier(
        n_estimators=200,
        max_depth=5,
        learning_rate=0.08,
        subsample=0.9,
        colsample_bytree=0.9,
        objective="binary:logistic",
        eval_metric="auc",
        n_jobs=4,
        random_state=42,
    )
    model.fit(X_train_balanced, y_train_balanced)

    probabilities = model.predict_proba(X_test)[:, 1]
    predictions = (probabilities >= 0.5).astype(int)

    roc_auc = float(roc_auc_score(y_test, probabilities))
    report = classification_report(y_test, predictions, output_dict=True)

    model_output.parent.mkdir(parents=True, exist_ok=True)
    payload = {
        "model": model,
        "feature_order": list(X.columns),
        "threshold": 0.5,
    }
    joblib.dump(payload, model_output)

    metrics = {
        "roc_auc": roc_auc,
        "classification_report": report,
        "n_train": int(len(X_train)),
        "n_test": int(len(X_test)),
    }
    metrics_path = model_output.with_suffix(".metrics.json")
    metrics_path.write_text(json.dumps(metrics, indent=2), encoding="utf-8")

    return metrics


def main() -> None:
    """CLI entrypoint for model training."""
    configure_logging("trainer")
    log = logging.getLogger(__name__)
    cfg = TrainingConfig()

    metrics = train_model(Path(cfg.data_path), Path(cfg.model_output_path))
    log.info("Training complete; ROC-AUC=%.5f", metrics["roc_auc"])


if __name__ == "__main__":
    main()
