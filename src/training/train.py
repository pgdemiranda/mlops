import argparse
import logging
import os

import duckdb
import mlflow
import mlflow.sklearn
import pandas as pd
from dotenv import load_dotenv
from mlflow import MlflowClient
from mlflow.exceptions import MlflowException
from mlflow.models import infer_signature
from sklearn.impute import SimpleImputer
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import accuracy_score, f1_score, log_loss, roc_auc_score
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import StandardScaler

from src.data.catalog import TABLE_ID, get_catalog
from src.features.store import (
    FEATURE_COLUMNS,
    FEATURE_REFS,
    FEATURE_VIEW_NAME,
    get_feature_store,
)

logger = logging.getLogger(__name__)

EXPERIMENT_NAME = "churn-baseline"
MODEL_NAME = "churn_classifier"
TARGET_COLUMN = "churned"


def train_baseline(
    snapshot_id: int | None = None,
    promote_champion: bool = False,
    recent_periods: int | None = None,
) -> dict[str, object]:
    load_dotenv()
    if recent_periods is None:
        env_periods = os.getenv("TRAIN_RECENT_PERIODS")
        if env_periods:
            recent_periods = int(env_periods)
    catalog = get_catalog()
    table = catalog.load_table(TABLE_ID)

    current = table.current_snapshot()
    if current is None:
        raise RuntimeError(f"Table {TABLE_ID} has no snapshots. Run seed_dataset first.")

    resolved_snapshot_id = snapshot_id or current.snapshot_id
    arrow_table = table.scan(snapshot_id=resolved_snapshot_id).to_arrow()

    con = duckdb.connect()
    try:
        con.execute("SET TimeZone = 'UTC'")
        con.register("churn_snapshot", arrow_table)
        entity_df = con.execute(
            """
            SELECT entity_id, event_timestamp, churned
            FROM churn_snapshot
            ORDER BY event_timestamp, entity_id
            """
        ).df()
    finally:
        con.close()

    entity_df["event_timestamp"] = pd.to_datetime(entity_df["event_timestamp"], utc=True)

    store = get_feature_store()
    dataset = store.get_historical_features(
        entity_df=entity_df,
        features=FEATURE_REFS,
    ).to_df()
    dataset["event_timestamp"] = pd.to_datetime(dataset["event_timestamp"], utc=True)

    unique_timestamps = sorted(dataset["event_timestamp"].unique())
    if recent_periods is not None:
        if recent_periods < 2:
            raise ValueError("recent_periods must be >= 2 (at least 1 train + 1 val period)")
        if len(unique_timestamps) > recent_periods:
            keep_timestamps = set(unique_timestamps[-recent_periods:])
            dataset = dataset[dataset["event_timestamp"].isin(keep_timestamps)]

    cutoff_ts = dataset["event_timestamp"].max()
    train_df = dataset[dataset["event_timestamp"] < cutoff_ts]
    val_df = dataset[dataset["event_timestamp"] == cutoff_ts]

    if train_df.empty or val_df.empty:
        raise RuntimeError(f"Temporal split produced empty partition at cutoff={cutoff_ts}")

    X_train = train_df[FEATURE_COLUMNS].astype(float)
    y_train = train_df[TARGET_COLUMN].astype(int)
    X_val = val_df[FEATURE_COLUMNS].astype(float)
    y_val = val_df[TARGET_COLUMN].astype(int)

    pipeline = Pipeline(
        [
            ("imputer", SimpleImputer(strategy="median")),
            ("scaler", StandardScaler()),
            ("classifier", LogisticRegression(max_iter=500, random_state=42)),
        ]
    )
    pipeline.fit(X_train, y_train)

    val_probs = pipeline.predict_proba(X_val)[:, 1]
    val_preds = (val_probs >= 0.5).astype(int)
    metrics = {
        "roc_auc": float(roc_auc_score(y_val, val_probs)),
        "f1": float(f1_score(y_val, val_preds)),
        "accuracy": float(accuracy_score(y_val, val_preds)),
        "log_loss": float(log_loss(y_val, val_probs)),
    }

    mlflow.set_tracking_uri(os.environ["MLFLOW_TRACKING_URI"])
    mlflow.set_experiment(EXPERIMENT_NAME)

    with mlflow.start_run(run_name=f"logreg-feast-snap-{resolved_snapshot_id}") as run:
        mlflow.set_tags(
            {
                "iceberg_table": TABLE_ID,
                "iceberg_snapshot_id": str(resolved_snapshot_id),
                "feature_source": "feast",
                "feast_feature_view": FEATURE_VIEW_NAME,
                "split_strategy": "temporal_last_period",
            }
        )
        mlflow.log_params(
            {
                "iceberg_table": TABLE_ID,
                "iceberg_snapshot_id": str(resolved_snapshot_id),
                "feature_source": "feast",
                "feast_feature_view": FEATURE_VIEW_NAME,
                "feature_count": len(FEATURE_COLUMNS),
                "features": ",".join(FEATURE_COLUMNS),
                "cutoff_timestamp": str(cutoff_ts),
                "train_recent_periods": str(recent_periods or "all"),
                "train_rows": len(train_df),
                "val_rows": len(val_df),
                "model_type": "LogisticRegression",
            }
        )
        mlflow.log_metrics(metrics)

        signature = infer_signature(X_train, pipeline.predict_proba(X_train)[:, 1])
        model_info = mlflow.sklearn.log_model(
            sk_model=pipeline,
            name="model",
            signature=signature,
            input_example=X_train.head(3),
            registered_model_name=MODEL_NAME,
            skops_trusted_types=["numpy.dtype"],
        )

    client = MlflowClient()
    version = str(model_info.registered_model_version)
    has_champion = True
    try:
        client.get_model_version_by_alias(MODEL_NAME, "champion")
    except MlflowException:
        has_champion = False

    assigned_alias = "champion" if (promote_champion or not has_champion) else "challenger"
    client.set_registered_model_alias(MODEL_NAME, assigned_alias, version)
    client.set_model_version_tag(
        MODEL_NAME, version, "iceberg_snapshot_id", str(resolved_snapshot_id)
    )
    client.set_model_version_tag(
        MODEL_NAME, version, "feast_feature_view", FEATURE_VIEW_NAME
    )

    logger.info(
        "Logged run_id=%s model=%s v%s (@%s) snapshot_id=%s roc_auc=%.4f f1=%.4f",
        run.info.run_id,
        MODEL_NAME,
        version,
        assigned_alias,
        resolved_snapshot_id,
        metrics["roc_auc"],
        metrics["f1"],
    )
    return {
        "run_id": run.info.run_id,
        "model_version": version,
        "alias": assigned_alias,
        "snapshot_id": resolved_snapshot_id,
        "metrics": metrics,
    }


def main() -> None:
    load_dotenv()
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    parser = argparse.ArgumentParser()
    parser.add_argument("--snapshot-id", type=int, default=None)
    parser.add_argument("--promote-champion", action="store_true")
    parser.add_argument("--recent-periods", type=int, default=None)
    args = parser.parse_args()
    train_baseline(
        snapshot_id=args.snapshot_id,
        promote_champion=args.promote_champion,
        recent_periods=args.recent_periods,
    )


if __name__ == "__main__":
    main()
