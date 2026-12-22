import argparse
import json
import logging
import os
import urllib.request
from typing import Any

import mlflow
from dotenv import load_dotenv
from mlflow.entities import SpanType

from src.features.store import FEATURE_COLUMNS, FEATURE_REFS, get_feature_store

logger = logging.getLogger(__name__)

TRACE_EXPERIMENT_NAME = "churn-agent-tracing"


@mlflow.trace(name="feast_online_lookup", span_type=SpanType.RETRIEVER)
def retrieve_customer_features(entity_id: int) -> dict[str, Any]:
    store = get_feature_store()
    online = store.get_online_features(
        features=FEATURE_REFS,
        entity_rows=[{"entity_id": entity_id}],
    ).to_dict()
    features = {col: online[col][0] for col in FEATURE_COLUMNS}
    if all(value is None for value in features.values()):
        raise ValueError(f"Entity {entity_id} not found in Feast online store")
    return features


@mlflow.trace(name="bentoml_predict_tool", span_type=SpanType.TOOL)
def score_churn_via_serving(entity_id: int) -> dict[str, Any]:
    base_url = os.getenv(
        "SERVING_URL",
        f"http://127.0.0.1:{os.getenv('SERVING_PORT', '8000')}",
    ).rstrip("/")
    url = f"{base_url}/predict"
    body = json.dumps({"entity_id": entity_id}).encode("utf-8")
    req = urllib.request.Request(
        url,
        data=body,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=30) as resp:
        return json.loads(resp.read().decode("utf-8"))


@mlflow.trace(name="retention_policy_guardrail", span_type=SpanType.GUARDRAIL)
def apply_retention_guardrails(
    features: dict[str, Any],
    score: dict[str, Any],
) -> dict[str, Any]:
    prob = float(score["churn_probability"])
    tickets = int(features.get("support_tickets_30d") or 0)
    recency = float(features.get("days_since_last_tx") or 0.0)
    spend = float(features.get("spend_30d") or 0.0)

    if tickets >= 3:
        primary_driver = "high_support_tickets"
    elif recency >= 15.0:
        primary_driver = "high_inactivity_recency"
    elif spend >= 2000.0:
        primary_driver = "high_value_account"
    else:
        primary_driver = "baseline_behavioral_pattern"

    if prob >= 0.70:
        risk_tier = "high"
        recommended_action = "proactive_retention_call_and_up_to_20pct_credit"
        max_auto_discount_pct = 20
        requires_human_approval = spend >= 2000.0
    elif prob >= 0.40:
        risk_tier = "medium"
        recommended_action = "automated_check_in_and_10pct_voucher"
        max_auto_discount_pct = 10
        requires_human_approval = False
    else:
        risk_tier = "low"
        recommended_action = "no_intervention_needed"
        max_auto_discount_pct = 0
        requires_human_approval = False

    return {
        "risk_tier": risk_tier,
        "primary_driver": primary_driver,
        "recommended_action": recommended_action,
        "max_auto_discount_pct": max_auto_discount_pct,
        "requires_human_approval": requires_human_approval,
    }


@mlflow.trace(name="churn_triage_agent", span_type=SpanType.AGENT)
def triage_customer(entity_id: int) -> dict[str, Any]:
    features = retrieve_customer_features(entity_id)
    score = score_churn_via_serving(entity_id)
    decision = apply_retention_guardrails(features, score)

    mlflow.update_current_trace(
        tags={
            "entity_id": str(entity_id),
            "model_version": str(score["model_version"]),
            "iceberg_snapshot_id": str(score["iceberg_snapshot_id"]),
            "risk_tier": str(decision["risk_tier"]),
            "requires_human_approval": str(decision["requires_human_approval"]).lower(),
        }
    )

    return {
        "entity_id": entity_id,
        "churn_probability": score["churn_probability"],
        "model_version": score["model_version"],
        "iceberg_snapshot_id": score["iceberg_snapshot_id"],
        **decision,
    }


def run_agent_triage(entity_ids: list[int]) -> list[dict[str, Any]]:
    load_dotenv()
    mlflow.set_tracking_uri(os.environ["MLFLOW_TRACKING_URI"])
    mlflow.set_experiment(TRACE_EXPERIMENT_NAME)

    outputs: list[dict[str, Any]] = []
    for eid in entity_ids:
        result = triage_customer(eid)
        mlflow.flush_trace_async_logging()
        trace_id = mlflow.get_last_active_trace_id()
        span_count = 0
        if trace_id:
            trace_obj = mlflow.get_trace(trace_id)
            if trace_obj is not None and trace_obj.data is not None:
                span_count = len(trace_obj.data.spans)
        result["trace_id"] = trace_id
        result["span_count"] = span_count
        outputs.append(result)
        logger.info(
            "Agent trace logged: entity_id=%d prob=%.4f tier=%s human_approval=%s model=v%s trace_id=%s spans=%d",
            eid,
            result["churn_probability"],
            result["risk_tier"],
            result["requires_human_approval"],
            result["model_version"],
            trace_id,
            span_count,
        )
    return outputs


def main() -> None:
    load_dotenv()
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    parser = argparse.ArgumentParser()
    parser.add_argument("--entity-ids", type=int, nargs="+", default=[1, 10, 20])
    args = parser.parse_args()
    run_agent_triage(args.entity_ids)


if __name__ == "__main__":
    main()
