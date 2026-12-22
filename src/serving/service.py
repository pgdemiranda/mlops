import logging
import os
import time
from typing import Annotated
from uuid import uuid4

import bentoml
import pandas as pd
from bentoml.exceptions import NotFound
from dotenv import load_dotenv
from pydantic import BaseModel, Field

from src.features.store import FEATURE_COLUMNS, FEATURE_REFS, get_feature_store
from src.serving.inference_logger import InferenceLogger, build_inference_record
from src.serving.model_loader import LoadedModel, load_champion_model

logger = logging.getLogger(__name__)

PREDICTION_THRESHOLD = 0.5


class PredictionItem(BaseModel):
    entity_id: int
    churn_probability: float
    churn_prediction: int
    model_version: str
    iceberg_snapshot_id: str
    request_id: str
    latency_ms: float


class BatchPredictionResponse(BaseModel):
    request_id: str
    model_version: str
    iceberg_snapshot_id: str
    count: int
    latency_ms: float
    predictions: list[PredictionItem]


class ModelInfoResponse(BaseModel):
    model_name: str
    model_version: str
    model_alias: str
    run_id: str
    iceberg_snapshot_id: str
    feast_feature_view: str
    feature_columns: list[str]


@bentoml.service(
    name="churn_prediction_service",
    traffic={"timeout": 30},
    workers=1,
)
class ChurnService:
    def __init__(self) -> None:
        load_dotenv()
        logging.basicConfig(
            level=os.getenv("LOG_LEVEL", "INFO").upper(),
            format="%(asctime)s %(levelname)s %(name)s %(message)s",
        )
        self._loaded_model: LoadedModel = load_champion_model()
        self._store = get_feature_store()
        self._inference_logger = InferenceLogger()

    def _score_entities(self, entity_ids: list[int]) -> tuple[str, float, list[PredictionItem]]:
        start = time.perf_counter()
        request_id = str(uuid4())

        online_dict = self._store.get_online_features(
            features=FEATURE_REFS,
            entity_rows=[{"entity_id": eid} for eid in entity_ids],
        ).to_dict()

        by_id = {
            int(eid): {col: online_dict[col][idx] for col in FEATURE_COLUMNS}
            for idx, eid in enumerate(online_dict["entity_id"])
        }

        missing = [
            eid for eid in entity_ids if all(by_id[eid][col] is None for col in FEATURE_COLUMNS)
        ]
        if missing:
            raise NotFound(f"Entities not found in online feature store: {missing}")

        frame = pd.DataFrame(
            [{col: by_id[eid][col] for col in FEATURE_COLUMNS} for eid in entity_ids],
            columns=FEATURE_COLUMNS,
        ).astype(float)

        probs = self._loaded_model.model.predict_proba(frame)[:, 1]
        preds = (probs >= PREDICTION_THRESHOLD).astype(int)
        latency_ms = round((time.perf_counter() - start) * 1000.0, 2)

        items: list[PredictionItem] = []
        log_records: list[dict[str, object]] = []
        for eid, prob, pred in zip(entity_ids, probs, preds, strict=True):
            prob_val = round(float(prob), 6)
            pred_val = int(pred)
            items.append(
                PredictionItem(
                    entity_id=eid,
                    churn_probability=prob_val,
                    churn_prediction=pred_val,
                    model_version=self._loaded_model.model_version,
                    iceberg_snapshot_id=self._loaded_model.iceberg_snapshot_id,
                    request_id=request_id,
                    latency_ms=latency_ms,
                )
            )
            log_records.append(
                build_inference_record(
                    request_id=request_id,
                    entity_id=eid,
                    features=by_id[eid],
                    churn_probability=prob_val,
                    churn_prediction=pred_val,
                    loaded_model=self._loaded_model,
                    latency_ms=latency_ms,
                )
            )

        self._inference_logger.log_predictions(log_records)
        return request_id, latency_ms, items

    @bentoml.api
    def model_info(self) -> ModelInfoResponse:
        return ModelInfoResponse(
            model_name=self._loaded_model.model_name,
            model_version=self._loaded_model.model_version,
            model_alias=self._loaded_model.model_alias,
            run_id=self._loaded_model.run_id,
            iceberg_snapshot_id=self._loaded_model.iceberg_snapshot_id,
            feast_feature_view=self._loaded_model.feast_feature_view,
            feature_columns=list(FEATURE_COLUMNS),
        )

    @bentoml.api
    def reload_model(self) -> ModelInfoResponse:
        self._loaded_model = load_champion_model()
        return self.model_info()

    @bentoml.api
    def predict(self, entity_id: Annotated[int, Field(gt=0)]) -> PredictionItem:
        _, _, items = self._score_entities([entity_id])
        return items[0]

    @bentoml.api
    def predict_batch(
        self,
        entity_ids: Annotated[
            list[Annotated[int, Field(gt=0)]],
            Field(min_length=1, max_length=100),
        ],
    ) -> BatchPredictionResponse:
        request_id, latency_ms, items = self._score_entities(entity_ids)
        return BatchPredictionResponse(
            request_id=request_id,
            model_version=self._loaded_model.model_version,
            iceberg_snapshot_id=self._loaded_model.iceberg_snapshot_id,
            count=len(items),
            latency_ms=latency_ms,
            predictions=items,
        )
