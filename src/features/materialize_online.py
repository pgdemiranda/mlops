import argparse
import logging
import os
from datetime import datetime, timezone

from dotenv import load_dotenv

from feature_repo.features import customer, customer_churn_features
from src.features.store import FEATURE_VIEW_NAME, get_feature_store

logger = logging.getLogger(__name__)


def materialize_online_features(full_refresh: bool = False) -> dict[str, object]:
    load_dotenv()
    store = get_feature_store()
    store.apply([customer, customer_churn_features])

    end_date = datetime.now(timezone.utc)
    if full_refresh:
        start_date = end_date - customer_churn_features.ttl
        store.materialize(start_date=start_date, end_date=end_date)
        mode = "full_refresh"
    else:
        store.materialize_incremental(end_date=end_date)
        mode = "incremental"

    logger.info(
        "Materialized online store: feature_view=%s mode=%s end_date=%s",
        FEATURE_VIEW_NAME,
        mode,
        end_date.isoformat(),
    )
    return {
        "feature_view": FEATURE_VIEW_NAME,
        "mode": mode,
        "end_date": end_date.isoformat(),
    }


def main() -> None:
    load_dotenv()
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    parser = argparse.ArgumentParser()
    parser.add_argument("--full-refresh", action="store_true")
    args = parser.parse_args()
    materialize_online_features(full_refresh=args.full_refresh)


if __name__ == "__main__":
    main()
