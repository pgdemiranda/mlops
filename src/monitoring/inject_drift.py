import argparse
import json
import logging
import os
import urllib.request
from datetime import timedelta, timezone
from pathlib import Path
from typing import Literal

import duckdb
import numpy as np
import pyarrow as pa
import redis
from dotenv import load_dotenv

from src.data.catalog import TABLE_ID, get_catalog
from src.data.seed_dataset import ARROW_SCHEMA, seed_dataset
from src.features.materialize_offline import materialize_offline_features
from src.features.materialize_online import materialize_online_features
from src.serving.inference_logger import DEFAULT_INFERENCE_LOG_PATH

logger = logging.getLogger(__name__)

DriftScenario = Literal["clean", "covariate", "concept", "nulls"]


def _send_batches_to_serving(
    entity_ids: list[int],
    batch_size: int = 100,
) -> dict[str, float | int]:
    port = os.getenv("SERVING_PORT", "8000")
    url = f"http://127.0.0.1:{port}/predict_batch"

    total = 0
    prob_sum = 0.0
    for idx in range(0, len(entity_ids), batch_size):
        chunk = entity_ids[idx : idx + batch_size]
        body = json.dumps({"entity_ids": chunk}).encode("utf-8")
        req = urllib.request.Request(
            url,
            data=body,
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=30) as resp:
            payload = json.loads(resp.read().decode("utf-8"))
        preds = payload["predictions"]
        total += len(preds)
        prob_sum += sum(float(item["churn_probability"]) for item in preds)

    mean_prob = round(prob_sum / max(total, 1), 4)
    logger.info("Sent %d entities to %s (mean_churn_prob=%.4f)", total, url, mean_prob)
    return {"served_entities": total, "mean_churn_prob": mean_prob}


def _flush_feast_redis() -> None:
    conn = os.getenv("FEAST_REDIS_CONNECTION_STRING", "127.0.0.1:6379")
    host_port = conn.split(",", 1)[0]
    host, _, port_str = host_port.partition(":")
    client = redis.Redis(host=host, port=int(port_str or "6379"))
    client.flushdb()
    client.close()
    logger.info("Flushed Feast Redis online store at %s", host_port)


def reset_to_baseline(clear_logs: bool = True) -> dict[str, object]:
    load_dotenv()
    snapshot_id = seed_dataset(overwrite=True)
    materialize_offline_features(snapshot_id=snapshot_id)
    _flush_feast_redis()
    materialize_online_features(full_refresh=True)

    if clear_logs:
        log_path = Path(os.getenv("INFERENCE_LOG_PATH", str(DEFAULT_INFERENCE_LOG_PATH)))
        if log_path.exists():
            log_path.unlink()
            logger.info("Cleared inference log at %s", log_path)

    logger.info("Reset baseline complete at snapshot_id=%s", snapshot_id)
    return {"snapshot_id": snapshot_id, "logs_cleared": clear_logs}


def inject_drift(
    scenario: DriftScenario,
    *,
    null_rate: float = 0.35,
    seed: int = 101,
    sync_serving: bool = False,
    clear_logs: bool = False,
    serving_sample_size: int = 200,
) -> dict[str, object]:
    load_dotenv()
    catalog = get_catalog()
    table = catalog.load_table(TABLE_ID)
    current = table.current_snapshot()
    if current is None:
        raise RuntimeError(f"Table {TABLE_ID} has no snapshots. Run seed_dataset first.")

    arrow_table = table.scan(snapshot_id=current.snapshot_id).to_arrow()
    con = duckdb.connect()
    try:
        con.execute("SET TimeZone = 'UTC'")
        con.register("churn_current", arrow_table)
        max_ts = con.execute("SELECT MAX(event_timestamp) FROM churn_current").fetchone()[0]
        latest_entities = con.execute(
            """
            SELECT entity_id, COALESCE(tenure_days, 300) AS tenure_days
            FROM churn_current
            WHERE event_timestamp = ?
            ORDER BY entity_id
            """,
            [max_ts],
        ).fetchall()
    finally:
        con.close()

    if max_ts.tzinfo is None:
        max_ts = max_ts.replace(tzinfo=timezone.utc)
    next_ts = max_ts + timedelta(days=14)

    entity_ids = [int(row[0]) for row in latest_entities]
    base_tenures = np.array([int(row[1]) for row in latest_entities], dtype=np.int64)
    n_entities = len(entity_ids)

    base_rng = np.random.default_rng(42)
    _ = base_rng.integers(30, 900, size=n_entities)
    entity_activity = base_rng.uniform(2.0, 18.0, size=n_entities)

    rng = np.random.default_rng(seed)
    tenure = base_tenures + 14

    if scenario == "covariate":
        tx = rng.poisson(lam=np.maximum(entity_activity * 0.45, 0.5))
        ticket = np.round(
            np.clip(rng.lognormal(mean=4.15, sigma=0.55, size=n_entities), 15.0, 500.0), 2
        )
        recency = np.round(
            np.clip(rng.exponential(scale=14.0, size=n_entities) + 12.0, 0.0, 45.0), 1
        )
        tickets = rng.poisson(lam=3.6, size=n_entities)
    else:
        tx = rng.poisson(lam=entity_activity)
        ticket = np.round(
            np.clip(rng.lognormal(mean=4.6, sigma=0.5, size=n_entities), 20.0, 500.0), 2
        )
        recency = np.round(
            np.clip(rng.exponential(scale=10.0, size=n_entities), 0.0, 45.0), 1
        )
        tickets = rng.poisson(lam=1.1, size=n_entities)

    if scenario == "concept":
        logit = (
            -0.3
            - 0.08 * recency
            - 0.45 * tickets
            + 0.14 * tx
            + 0.002 * tenure
            + 0.004 * ticket
        )
    else:
        logit = (
            -0.4
            + 0.08 * recency
            + 0.55 * tickets
            - 0.14 * tx
            - 0.002 * tenure
            - 0.003 * ticket
        )

    probs = 1.0 / (1.0 + np.exp(-logit))
    labels = (rng.random(n_entities) < probs).astype(np.int64)

    avg_tickets_col: list[float | None] = ticket.tolist()
    recency_col: list[float | None] = recency.tolist()
    if scenario == "nulls":
        ticket_mask = rng.random(n_entities) < null_rate
        recency_mask = rng.random(n_entities) < null_rate
        avg_tickets_col = [
            None if ticket_mask[i] else float(ticket[i]) for i in range(n_entities)
        ]
        recency_col = [
            None if recency_mask[i] else float(recency[i]) for i in range(n_entities)
        ]

    batch_id = f"drift_{scenario}_{next_ts.strftime('%Y%m%d')}"
    batch_table = pa.Table.from_pydict(
        {
            "entity_id": entity_ids,
            "event_timestamp": [next_ts] * n_entities,
            "tx_count_30d": tx.tolist(),
            "avg_ticket_30d": avg_tickets_col,
            "days_since_last_tx": recency_col,
            "support_tickets_30d": tickets.tolist(),
            "tenure_days": tenure.tolist(),
            "churned": labels.tolist(),
            "batch_id": [batch_id] * n_entities,
        },
        schema=ARROW_SCHEMA,
    )

    table.append(batch_table)
    table.refresh()
    new_snapshot = table.current_snapshot()
    if new_snapshot is None:
        raise RuntimeError(f"Append failed to create snapshot for {TABLE_ID}")

    churn_rate = float(labels.mean())
    logger.info(
        "Appended scenario=%s batch_id=%s rows=%d event_ts=%s churn_rate=%.3f snapshot_id=%s",
        scenario,
        batch_id,
        n_entities,
        next_ts.isoformat(),
        churn_rate,
        new_snapshot.snapshot_id,
    )

    result: dict[str, object] = {
        "scenario": scenario,
        "batch_id": batch_id,
        "event_timestamp": next_ts.isoformat(),
        "snapshot_id": new_snapshot.snapshot_id,
        "rows": n_entities,
        "churn_rate": round(churn_rate, 4),
    }

    if sync_serving:
        if clear_logs:
            log_path = Path(os.getenv("INFERENCE_LOG_PATH", str(DEFAULT_INFERENCE_LOG_PATH)))
            if log_path.exists():
                log_path.unlink()
        materialize_offline_features(snapshot_id=new_snapshot.snapshot_id)
        materialize_online_features(full_refresh=True)
        serving_stats = _send_batches_to_serving(entity_ids[:serving_sample_size])
        result.update(serving_stats)

    return result


def main() -> None:
    load_dotenv()
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--scenario",
        choices=["clean", "covariate", "concept", "nulls"],
        default="covariate",
    )
    parser.add_argument("--null-rate", type=float, default=0.35)
    parser.add_argument("--seed", type=int, default=101)
    parser.add_argument("--sync-serving", action="store_true")
    parser.add_argument("--clear-logs", action="store_true")
    parser.add_argument("--reset", action="store_true")
    args = parser.parse_args()

    if args.reset:
        reset_to_baseline(clear_logs=True)
        return

    inject_drift(
        scenario=args.scenario,
        null_rate=args.null_rate,
        seed=args.seed,
        sync_serving=args.sync_serving,
        clear_logs=args.clear_logs,
    )


if __name__ == "__main__":
    main()
