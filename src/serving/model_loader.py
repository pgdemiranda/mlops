import logging
import os
from dataclasses import dataclass
from typing import Any

import mlflow
import mlflow.sklearn
from dotenv import load_dotenv
from mlflow import MlflowClient

logger = logging.getLogger(__name__)

DEFAULT_MODEL_NAME = "churn_classifier"
DEFAULT_MODEL_ALIAS = "champion"


@dataclass(frozen=True)
class LoadedModel:
    model: Any
    model_name: str
    model_alias: str
    model_version: str
    run_id: str
    iceberg_snapshot_id: str
    feast_feature_view: str


def load_champion_model(
    model_name: str | None = None,
    model_alias: str | None = None,
) -> LoadedModel:
    load_dotenv()
    tracking_uri = os.environ["MLFLOW_TRACKING_URI"]
    mlflow.set_tracking_uri(tracking_uri)

    resolved_name = model_name or os.getenv("MLFLOW_MODEL_NAME", DEFAULT_MODEL_NAME)
    resolved_alias = model_alias or os.getenv("MLFLOW_MODEL_ALIAS", DEFAULT_MODEL_ALIAS)

    client = MlflowClient()
    model_version = client.get_model_version_by_alias(resolved_name, resolved_alias)
    tags = model_version.tags or {}

    model_uri = f"models:/{resolved_name}@{resolved_alias}"
    model = mlflow.sklearn.load_model(model_uri)

    loaded = LoadedModel(
        model=model,
        model_name=resolved_name,
        model_alias=resolved_alias,
        model_version=str(model_version.version),
        run_id=str(model_version.run_id),
        iceberg_snapshot_id=str(tags.get("iceberg_snapshot_id", "unknown")),
        feast_feature_view=str(tags.get("feast_feature_view", "unknown")),
    )
    logger.info(
        "Loaded model=%s v%s (@%s) snapshot_id=%s feature_view=%s",
        loaded.model_name,
        loaded.model_version,
        loaded.model_alias,
        loaded.iceberg_snapshot_id,
        loaded.feast_feature_view,
    )
    return loaded


def main() -> None:
    load_dotenv()
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    load_champion_model()


if __name__ == "__main__":
    main()
