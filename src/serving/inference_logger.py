import json
import os
import threading
from collections.abc import Mapping, Sequence
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from dotenv import load_dotenv

from src.features.store import FEATURE_COLUMNS
from src.serving.model_loader import LoadedModel

DEFAULT_INFERENCE_LOG_PATH = Path("data/inference_logs/predictions.jsonl")


class InferenceLogger:
    def __init__(self, log_path: Path | None = None) -> None:
        load_dotenv()
        self.log_path = log_path or Path(
            os.getenv("INFERENCE_LOG_PATH", str(DEFAULT_INFERENCE_LOG_PATH))
        )
        self._lock = threading.Lock()

    def log_predictions(self, records: Sequence[Mapping[str, Any]]) -> None:
        if not records:
            return
        self.log_path.parent.mkdir(parents=True, exist_ok=True)
        lines = [json.dumps(dict(record), ensure_ascii=False) for record in records]
        payload = "\n".join(lines) + "\n"
        with self._lock:
            with self.log_path.open("a", encoding="utf-8") as handle:
                handle.write(payload)
                handle.flush()


def build_inference_record(
    *,
    request_id: str,
    entity_id: int,
    features: Mapping[str, Any],
    churn_probability: float,
    churn_prediction: int,
    loaded_model: LoadedModel,
    latency_ms: float,
) -> dict[str, Any]:
    record: dict[str, Any] = {
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "request_id": request_id,
        "entity_id": int(entity_id),
    }
    for col in FEATURE_COLUMNS:
        record[col] = features.get(col)
    record.update(
        {
            "churn_probability": round(float(churn_probability), 6),
            "churn_prediction": int(churn_prediction),
            "model_name": loaded_model.model_name,
            "model_version": loaded_model.model_version,
            "model_alias": loaded_model.model_alias,
            "iceberg_snapshot_id": loaded_model.iceberg_snapshot_id,
            "feast_feature_view": loaded_model.feast_feature_view,
            "latency_ms": round(float(latency_ms), 2),
        }
    )
    return record
