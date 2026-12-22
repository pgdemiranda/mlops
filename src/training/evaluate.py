import argparse
import json
import logging
import os
import urllib.error
import urllib.request
from typing import Any

import duckdb
import mlflow
import numpy as np
import pandas as pd
from dotenv import load_dotenv
from mlflow import MlflowClient
from mlflow.exceptions import MlflowException
from sklearn.metrics import f1_score, log_loss, roc_auc_score

from src.data.catalog import TABLE_ID, get_catalog
from src.features.store import FEATURE_COLUMNS, FEATURE_REFS, get_feature_store
from src.serving.model_loader import DEFAULT_MODEL_NAME, load_champion_model

logger = logging.getLogger(__name__)

EVAL_EXPERIMENT_NAME = "churn-evaluation"


def _reload_serving_model() -> dict[str, object]:
    base_url = os.getenv(
        "SERVING_URL",
        f"http://127.0.0.1:{os.getenv('SERVING_PORT', '8000')}",
    ).rstrip("/")
    url = f"{base_url}/reload_model"
    req = urllib.request.Request(
        url,
        data=b"{}",
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            payload = json.loads(resp.read().decode("utf-8"))
        logger.info(
            "Reloaded serving at %s -> active_version=%s",
            url,
            payload.get("model_version"),
        )
        return {
            "reloaded": True,
            "active_version": payload.get("model_version"),
            "url": url,
        }
    except (urllib.error.URLError, TimeoutError, OSError) as exc:
        logger.warning("Failed to reload serving at %s: %s", url, exc)
        return {"reloaded": False, "error": str(exc), "url": url}


def _load_validation_dataset(snapshot_id: int | None = None) -> tuple[pd.DataFrame, int]:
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
        max_ts = con.execute("SELECT MAX(event_timestamp) FROM churn_snapshot").fetchone()[0]
        entity_df = con.execute(
            """
            SELECT entity_id, event_timestamp, churned
            FROM churn_snapshot
            WHERE event_timestamp = ?
            ORDER BY entity_id
            """,
            [max_ts],
        ).df()
    finally:
        con.close()

    entity_df["event_timestamp"] = pd.to_datetime(entity_df["event_timestamp"], utc=True)
    store = get_feature_store()
    val_df = store.get_historical_features(
        entity_df=entity_df,
        features=FEATURE_REFS,
    ).to_df()
    if val_df.empty:
        raise RuntimeError(f"Empty validation dataset at snapshot_id={resolved_snapshot_id}")
    return val_df, resolved_snapshot_id


def _evaluate_model(model: Any, val_df: pd.DataFrame) -> dict[str, float | bool]:
    X_val = val_df[FEATURE_COLUMNS].astype(float)
    y_val = val_df["churned"].astype(int)

    probs = model.predict_proba(X_val)[:, 1]
    preds = (probs >= 0.5).astype(int)
    has_nan = bool(np.isnan(probs).any())

    global_auc = round(float(roc_auc_score(y_val, probs)), 4)
    global_f1 = round(float(f1_score(y_val, preds)), 4)
    global_ll = round(float(log_loss(y_val, probs)), 4)

    median_recency = float(X_val["days_since_last_tx"].median())
    slice_mask = X_val["days_since_last_tx"] >= median_recency
    if y_val[slice_mask].nunique() == 2:
        slice_auc = round(float(roc_auc_score(y_val[slice_mask], probs[slice_mask])), 4)
    else:
        slice_auc = global_auc

    return {
        "has_nan": has_nan,
        "roc_auc": global_auc,
        "f1": global_f1,
        "log_loss": global_ll,
        "slice_roc_auc": slice_auc,
    }


def evaluate_and_promote(
    *,
    snapshot_id: int | None = None,
    model_name: str | None = None,
    champion_alias: str = "champion",
    challenger_alias: str = "challenger",
    min_roc_auc: float = 0.70,
    min_slice_roc_auc: float = 0.65,
    min_delta: float = 0.005,
    reload_serving: bool = True,
) -> dict[str, object]:
    load_dotenv()
    resolved_name = model_name or os.getenv("MLFLOW_MODEL_NAME", DEFAULT_MODEL_NAME)
    mlflow.set_tracking_uri(os.environ["MLFLOW_TRACKING_URI"])
    client = MlflowClient()

    champion = load_champion_model(model_name=resolved_name, model_alias=champion_alias)
    try:
        challenger = load_champion_model(
            model_name=resolved_name, model_alias=challenger_alias
        )
    except MlflowException:
        logger.info("No @%s alias found for %s; skipping promotion.", challenger_alias, resolved_name)
        return {
            "promoted": False,
            "reason": "missing_challenger",
            "champion_version": champion.model_version,
            "challenger_version": None,
        }

    if challenger.model_version == champion.model_version:
        logger.info(
            "@%s and @%s point to the same version v%s; skipping promotion.",
            challenger_alias,
            champion_alias,
            champion.model_version,
        )
        return {
            "promoted": False,
            "reason": "challenger_equals_champion",
            "champion_version": champion.model_version,
            "challenger_version": challenger.model_version,
        }

    val_df, resolved_snapshot_id = _load_validation_dataset(snapshot_id=snapshot_id)
    champ_metrics = _evaluate_model(champion.model, val_df)
    chall_metrics = _evaluate_model(challenger.model, val_df)

    roc_auc_delta = round(
        float(chall_metrics["roc_auc"]) - float(champ_metrics["roc_auc"]), 4
    )
    checks = {
        "no_nan_probs": not bool(chall_metrics["has_nan"]),
        "meets_min_roc_auc": float(chall_metrics["roc_auc"]) >= min_roc_auc,
        "meets_min_slice_roc_auc": float(chall_metrics["slice_roc_auc"]) >= min_slice_roc_auc,
        "beats_champion_margin": roc_auc_delta >= min_delta,
    }
    failed_checks = [name for name, passed in checks.items() if not passed]
    promoted = len(failed_checks) == 0

    mlflow.set_experiment(EVAL_EXPERIMENT_NAME)
    with mlflow.start_run(
        run_name=f"gate-v{challenger.model_version}-vs-v{champion.model_version}"
    ) as run:
        mlflow.set_tags(
            {
                "iceberg_snapshot_id": str(resolved_snapshot_id),
                "gate_decision": "promoted" if promoted else "rejected",
                "failed_checks": ",".join(failed_checks) if failed_checks else "none",
            }
        )
        mlflow.log_params(
            {
                "model_name": resolved_name,
                "champion_version": champion.model_version,
                "challenger_version": challenger.model_version,
                "iceberg_snapshot_id": str(resolved_snapshot_id),
                "val_rows": len(val_df),
                "min_roc_auc": min_roc_auc,
                "min_slice_roc_auc": min_slice_roc_auc,
                "min_delta": min_delta,
            }
        )
        mlflow.log_metrics(
            {
                "champion_roc_auc": float(champ_metrics["roc_auc"]),
                "challenger_roc_auc": float(chall_metrics["roc_auc"]),
                "roc_auc_delta": roc_auc_delta,
                "champion_f1": float(champ_metrics["f1"]),
                "challenger_f1": float(chall_metrics["f1"]),
                "champion_log_loss": float(champ_metrics["log_loss"]),
                "challenger_log_loss": float(chall_metrics["log_loss"]),
                "champion_slice_roc_auc": float(champ_metrics["slice_roc_auc"]),
                "challenger_slice_roc_auc": float(chall_metrics["slice_roc_auc"]),
            }
        )

    serving_status: dict[str, object] = {"reloaded": False}
    if promoted:
        client.set_registered_model_alias(
            resolved_name, champion_alias, challenger.model_version
        )
        client.set_model_version_tag(
            resolved_name, challenger.model_version, "promoted_by", "ct_gate"
        )
        client.set_model_version_tag(
            resolved_name,
            challenger.model_version,
            "promotion_roc_auc_delta",
            str(roc_auc_delta),
        )
        client.set_model_version_tag(
            resolved_name,
            challenger.model_version,
            "promoted_on_snapshot_id",
            str(resolved_snapshot_id),
        )
        if reload_serving:
            serving_status = _reload_serving_model()

    logger.info(
        "Gate result: promoted=%s champion=v%s (auc=%.4f) challenger=v%s (auc=%.4f, slice=%.4f, delta=%+.4f) failed=%s serving_reloaded=%s",
        promoted,
        champion.model_version,
        champ_metrics["roc_auc"],
        challenger.model_version,
        chall_metrics["roc_auc"],
        chall_metrics["slice_roc_auc"],
        roc_auc_delta,
        failed_checks,
        serving_status.get("reloaded", False),
    )
    return {
        "eval_run_id": run.info.run_id,
        "promoted": promoted,
        "failed_checks": failed_checks,
        "snapshot_id": resolved_snapshot_id,
        "champion_version": champion.model_version,
        "challenger_version": challenger.model_version,
        "champion_roc_auc": champ_metrics["roc_auc"],
        "challenger_roc_auc": chall_metrics["roc_auc"],
        "challenger_slice_roc_auc": chall_metrics["slice_roc_auc"],
        "roc_auc_delta": roc_auc_delta,
        "serving_reloaded": bool(serving_status.get("reloaded", False)),
    }


def main() -> None:
    load_dotenv()
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    parser = argparse.ArgumentParser()
    parser.add_argument("--snapshot-id", type=int, default=None)
    parser.add_argument("--min-roc-auc", type=float, default=0.70)
    parser.add_argument("--min-slice-roc-auc", type=float, default=0.65)
    parser.add_argument("--min-delta", type=float, default=0.005)
    parser.add_argument("--no-reload-serving", action="store_true")
    args = parser.parse_args()
    evaluate_and_promote(
        snapshot_id=args.snapshot_id,
        min_roc_auc=args.min_roc_auc,
        min_slice_roc_auc=args.min_slice_roc_auc,
        min_delta=args.min_delta,
        reload_serving=not args.no_reload_serving,
    )


if __name__ == "__main__":
    main()
