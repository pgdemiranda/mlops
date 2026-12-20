from dagster import Definitions, MetadataValue, Output, asset

from src.data.seed_dataset import seed_dataset
from src.training.train import train_baseline


@asset(group_name="foundation")
def iceberg_customer_churn() -> Output[int]:
    snapshot_id = seed_dataset(overwrite=False)
    return Output(
        snapshot_id,
        metadata={"iceberg_snapshot_id": MetadataValue.text(str(snapshot_id))},
    )


@asset(group_name="foundation")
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


defs = Definitions(assets=[iceberg_customer_churn, baseline_churn_model])
