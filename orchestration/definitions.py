import json
import os
from pathlib import Path

from dagster import (
    AssetSelection,
    Config,
    DefaultSensorStatus,
    Definitions,
    MetadataValue,
    Output,
    RunRequest,
    SensorEvaluationContext,
    SkipReason,
    asset,
    define_asset_job,
    sensor,
)

from src.data.seed_dataset import seed_dataset
from src.features.materialize_offline import materialize_offline_features
from src.features.materialize_online import materialize_online_features
from src.features.validate_store import validate_feature_store
from src.training.evaluate import evaluate_and_promote
from src.training.train import train_baseline


class TrainConfig(Config):
    recent_periods: int | None = None


@asset(group_name="foundation")
def iceberg_customer_churn() -> Output[int]:
    snapshot_id = seed_dataset(overwrite=False)
    return Output(
        snapshot_id,
        metadata={"iceberg_snapshot_id": MetadataValue.text(str(snapshot_id))},
    )


@asset(group_name="features")
def offline_feature_parquet(iceberg_customer_churn: int) -> Output[dict[str, object]]:
    result = materialize_offline_features(snapshot_id=iceberg_customer_churn)
    return Output(
        result,
        metadata={
            "iceberg_snapshot_id": MetadataValue.text(str(result["snapshot_id"])),
            "output_path": MetadataValue.text(str(result["output_path"])),
            "row_count": MetadataValue.int(int(result["row_count"])),
            "entity_count": MetadataValue.int(int(result["entity_count"])),
            "min_timestamp": MetadataValue.text(str(result["min_timestamp"])),
            "max_timestamp": MetadataValue.text(str(result["max_timestamp"])),
        },
    )


@asset(group_name="features", deps=[offline_feature_parquet])
def feast_online_store() -> Output[dict[str, object]]:
    materialization = materialize_online_features(full_refresh=True)
    validation = validate_feature_store()
    combined = {**materialization, **validation}
    return Output(
        combined,
        metadata={
            "feature_view": MetadataValue.text(str(materialization["feature_view"])),
            "mode": MetadataValue.text(str(materialization["mode"])),
            "end_date": MetadataValue.text(str(materialization["end_date"])),
            "point_in_time_ok": MetadataValue.bool(bool(validation["point_in_time_ok"])),
            "parity_checked_entities": MetadataValue.int(
                int(validation["parity_checked_entities"])
            ),
            "online_latency_ms": MetadataValue.float(float(validation["online_latency_ms"])),
        },
    )


@asset(group_name="training", deps=[feast_online_store])
def baseline_churn_model(
    iceberg_customer_churn: int,
    config: TrainConfig,
) -> Output[dict[str, object]]:
    result = train_baseline(
        snapshot_id=iceberg_customer_churn,
        recent_periods=config.recent_periods,
    )
    metrics = result["metrics"]
    return Output(
        result,
        metadata={
            "run_id": MetadataValue.text(str(result["run_id"])),
            "model_version": MetadataValue.text(str(result["model_version"])),
            "alias": MetadataValue.text(str(result["alias"])),
            "iceberg_snapshot_id": MetadataValue.text(str(result["snapshot_id"])),
            "roc_auc": MetadataValue.float(float(metrics["roc_auc"])),
            "f1": MetadataValue.float(float(metrics["f1"])),
        },
    )


@asset(group_name="training", deps=[baseline_churn_model])
def model_promotion_gate(iceberg_customer_churn: int) -> Output[dict[str, object]]:
    result = evaluate_and_promote(snapshot_id=iceberg_customer_churn)
    metadata: dict[str, MetadataValue] = {
        "promoted": MetadataValue.bool(bool(result["promoted"])),
        "champion_version": MetadataValue.text(str(result.get("champion_version"))),
        "challenger_version": MetadataValue.text(str(result.get("challenger_version"))),
        "serving_reloaded": MetadataValue.bool(bool(result.get("serving_reloaded", False))),
    }
    if "champion_roc_auc" in result:
        metadata["champion_roc_auc"] = MetadataValue.float(float(result["champion_roc_auc"]))
        metadata["challenger_roc_auc"] = MetadataValue.float(float(result["challenger_roc_auc"]))
        metadata["roc_auc_delta"] = MetadataValue.float(float(result["roc_auc_delta"]))
    return Output(result, metadata=metadata)


ct_retraining_job = define_asset_job(
    name="ct_retraining_job",
    selection=AssetSelection.all(),
)


@sensor(
    job=ct_retraining_job,
    minimum_interval_seconds=30,
    default_status=DefaultSensorStatus.RUNNING,
)
def drift_retraining_sensor(
    context: SensorEvaluationContext,
) -> RunRequest | SkipReason:
    report_dir = Path(os.getenv("DRIFT_REPORT_DIR", "reports/drift"))
    summary_path = report_dir / "latest_drift_summary.json"
    if not summary_path.exists():
        return SkipReason(f"No drift summary found at {summary_path}.")

    summary = json.loads(summary_path.read_text(encoding="utf-8"))
    if not summary.get("drift_detected", False):
        return SkipReason("Latest drift check reported no drift.")

    snapshot_id = str(summary.get("iceberg_snapshot_id", "unknown"))
    checked_at = str(summary.get("checked_at", "unknown"))
    event_key = f"{snapshot_id}:{checked_at}"
    if context.cursor == event_key:
        return SkipReason(f"Drift event {event_key} already processed.")

    reasons = [str(item) for item in summary.get("reasons", [])]
    recent_periods = 2 if "concept_drift" in reasons else None

    context.update_cursor(event_key)
    return RunRequest(
        run_key=event_key,
        run_config={
            "ops": {
                "baseline_churn_model": {
                    "config": {"recent_periods": recent_periods},
                }
            }
        },
        tags={
            "trigger": "drift_retraining_sensor",
            "iceberg_snapshot_id": snapshot_id,
            "drift_reasons": ",".join(reasons),
        },
    )


defs = Definitions(
    assets=[
        iceberg_customer_churn,
        offline_feature_parquet,
        feast_online_store,
        baseline_churn_model,
        model_promotion_gate,
    ],
    jobs=[ct_retraining_job],
    sensors=[drift_retraining_sensor],
)
