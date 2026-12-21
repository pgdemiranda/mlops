from dagster import Definitions, MetadataValue, Output, asset

from src.data.seed_dataset import seed_dataset
from src.features.materialize_offline import materialize_offline_features
from src.features.materialize_online import materialize_online_features
from src.features.validate_store import validate_feature_store
from src.training.train import train_baseline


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
    materialization = materialize_online_features()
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
def baseline_churn_model(iceberg_customer_churn: int) -> Output[dict[str, object]]:
    result = train_baseline(snapshot_id=iceberg_customer_churn)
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


defs = Definitions(
    assets=[
        iceberg_customer_churn,
        offline_feature_parquet,
        feast_online_store,
        baseline_churn_model,
    ]
)
