import logging
import math
import os
import time
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
from dotenv import load_dotenv

from src.features.materialize_offline import DEFAULT_OFFLINE_PARQUET
from src.features.store import FEATURE_COLUMNS, FEATURE_REFS, get_feature_store

logger = logging.getLogger(__name__)


def _values_equal(left: object, right: object) -> bool:
    if pd.isna(left) and pd.isna(right):
        return True
    if pd.isna(left) or pd.isna(right):
        return False
    if isinstance(left, float) or isinstance(right, float):
        return math.isclose(float(left), float(right), rel_tol=1e-9, abs_tol=1e-9)
    return left == right


def validate_feature_store(sample_size: int = 20) -> dict[str, object]:
    load_dotenv()
    parquet_path = Path(
        os.getenv("FEAST_OFFLINE_PARQUET_PATH", str(DEFAULT_OFFLINE_PARQUET))
    )
    offline_df = pd.read_parquet(parquet_path)
    store = get_feature_store()

    mid_ts = datetime(2026, 7, 29, 0, 0, 0, tzinfo=timezone.utc)
    as_of_ts = datetime(2026, 8, 5, 12, 0, 0, tzinfo=timezone.utc)
    before_ts = datetime(2026, 6, 15, 0, 0, 0, tzinfo=timezone.utc)

    entity_df = pd.DataFrame(
        {
            "case_id": ["exact", "as_of", "before_history"],
            "entity_id": [1, 1, 1],
            "event_timestamp": [mid_ts, as_of_ts, before_ts],
        }
    )
    hist_df = (
        store.get_historical_features(entity_df=entity_df, features=FEATURE_REFS)
        .to_df()
        .set_index("case_id")
    )

    expected_mid = offline_df[
        (offline_df["entity_id"] == 1)
        & (offline_df["event_timestamp"] == pd.Timestamp(mid_ts))
    ].iloc[0]

    for case_id in ("exact", "as_of"):
        row = hist_df.loc[case_id]
        for col in FEATURE_COLUMNS:
            if not _values_equal(row[col], expected_mid[col]):
                raise AssertionError(
                    f"Point-in-time mismatch ({case_id}) on {col}: "
                    f"got={row[col]!r}, expected={expected_mid[col]!r}"
                )

    before_row = hist_df.loc["before_history"]
    for col in FEATURE_COLUMNS:
        if not pd.isna(before_row[col]):
            raise AssertionError(
                f"Future leakage detected (before_history) on {col}: got={before_row[col]!r}"
            )

    max_ts = offline_df["event_timestamp"].max()
    latest_df = (
        offline_df[offline_df["event_timestamp"] == max_ts]
        .sort_values("entity_id")
        .head(sample_size)
    )
    entity_ids = latest_df["entity_id"].astype(int).tolist()

    start = time.perf_counter()
    online_dict = store.get_online_features(
        features=FEATURE_REFS,
        entity_rows=[{"entity_id": eid} for eid in entity_ids],
    ).to_dict()
    online_latency_ms = (time.perf_counter() - start) * 1000.0

    online_by_id = {
        int(eid): {col: online_dict[col][idx] for col in FEATURE_COLUMNS}
        for idx, eid in enumerate(online_dict["entity_id"])
    }

    for _, expected_row in latest_df.iterrows():
        eid = int(expected_row["entity_id"])
        actual_row = online_by_id[eid]
        for col in FEATURE_COLUMNS:
            if not _values_equal(actual_row[col], expected_row[col]):
                raise AssertionError(
                    f"Offline/online skew for entity_id={eid} col={col}: "
                    f"online={actual_row[col]!r}, offline={expected_row[col]!r}"
                )

    logger.info(
        "Validation passed: point_in_time=OK, offline_online_parity=OK (%d entities, %.2f ms)",
        len(entity_ids),
        online_latency_ms,
    )
    return {
        "point_in_time_ok": True,
        "parity_checked_entities": len(entity_ids),
        "online_latency_ms": round(online_latency_ms, 2),
    }


def main() -> None:
    load_dotenv()
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    validate_feature_store()


if __name__ == "__main__":
    main()
