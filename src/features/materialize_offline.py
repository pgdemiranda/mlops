import argparse
import logging
import os
from pathlib import Path

import duckdb
from dotenv import load_dotenv

from src.data.catalog import TABLE_ID, get_catalog

logger = logging.getLogger(__name__)

DEFAULT_OFFLINE_PARQUET = Path("feature_repo/data/customer_churn_features.parquet")

FEATURE_QUERY = """
SELECT
    entity_id,
    event_timestamp,
    tx_count_30d,
    avg_ticket_30d,
    days_since_last_tx,
    support_tickets_30d,
    tenure_days,
    CASE
        WHEN tx_count_30d IS NULL OR avg_ticket_30d IS NULL THEN NULL
        ELSE ROUND(CAST(tx_count_30d AS DOUBLE) * avg_ticket_30d, 2)
    END AS spend_30d,
    CASE
        WHEN tx_count_30d IS NULL OR support_tickets_30d IS NULL THEN NULL
        ELSE ROUND(CAST(support_tickets_30d AS DOUBLE) / GREATEST(tx_count_30d, 1), 4)
    END AS tickets_per_tx,
    CURRENT_TIMESTAMP AS created_timestamp
FROM churn_snapshot
ORDER BY event_timestamp, entity_id
"""


def materialize_offline_features(
    snapshot_id: int | None = None,
    output_path: Path | None = None,
) -> dict[str, object]:
    load_dotenv()
    catalog = get_catalog()
    table = catalog.load_table(TABLE_ID)

    current = table.current_snapshot()
    if current is None:
        raise RuntimeError(f"Table {TABLE_ID} has no snapshots. Run seed_dataset first.")

    resolved_snapshot_id = snapshot_id or current.snapshot_id
    target_path = output_path or Path(
        os.getenv("FEAST_OFFLINE_PARQUET_PATH", str(DEFAULT_OFFLINE_PARQUET))
    )
    target_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = target_path.with_suffix(".parquet.tmp")

    arrow_table = table.scan(snapshot_id=resolved_snapshot_id).to_arrow()

    con = duckdb.connect()
    try:
        con.execute("SET TimeZone = 'UTC'")
        con.register("churn_snapshot", arrow_table)
        con.execute(f"COPY ({FEATURE_QUERY}) TO '{tmp_path.as_posix()}' (FORMAT PARQUET)")
        stats = con.execute(
            """
            SELECT
                COUNT(*),
                COUNT(DISTINCT entity_id),
                MIN(event_timestamp),
                MAX(event_timestamp)
            FROM churn_snapshot
            """
        ).fetchone()
    finally:
        con.close()

    tmp_path.replace(target_path)

    row_count, entity_count, min_ts, max_ts = stats
    logger.info(
        "Materialized offline features: snapshot_id=%s rows=%d entities=%d range=[%s, %s] path=%s",
        resolved_snapshot_id,
        row_count,
        entity_count,
        min_ts,
        max_ts,
        target_path,
    )
    return {
        "snapshot_id": resolved_snapshot_id,
        "output_path": str(target_path),
        "row_count": int(row_count),
        "entity_count": int(entity_count),
        "min_timestamp": str(min_ts),
        "max_timestamp": str(max_ts),
    }


def main() -> None:
    load_dotenv()
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    parser = argparse.ArgumentParser()
    parser.add_argument("--snapshot-id", type=int, default=None)
    parser.add_argument("--output", type=Path, default=None)
    args = parser.parse_args()
    materialize_offline_features(snapshot_id=args.snapshot_id, output_path=args.output)


if __name__ == "__main__":
    main()
