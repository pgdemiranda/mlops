import os
from pathlib import Path

from dotenv import load_dotenv
from feast import FeatureStore

DEFAULT_REPO_PATH = Path("feature_repo")
FEATURE_VIEW_NAME = "customer_churn_features"
FEATURE_COLUMNS = [
    "tx_count_30d",
    "avg_ticket_30d",
    "days_since_last_tx",
    "support_tickets_30d",
    "tenure_days",
    "spend_30d",
    "tickets_per_tx",
]
FEATURE_REFS = [f"{FEATURE_VIEW_NAME}:{col}" for col in FEATURE_COLUMNS]


def get_feature_store(repo_path: Path | None = None) -> FeatureStore:
    load_dotenv()
    resolved = repo_path or Path(os.getenv("FEAST_REPO_PATH", str(DEFAULT_REPO_PATH)))
    return FeatureStore(repo_path=str(resolved))
