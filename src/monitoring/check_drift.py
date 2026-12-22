import argparse
import json
import logging
import os
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Literal

import duckdb
import pandas as pd
from dotenv import load_dotenv
from evidently import Report
from evidently.presets import DataDriftPreset, DataSummaryPreset
from sklearn.metrics import f1_score, roc_auc_score

from src.data.catalog import TABLE_ID, get_catalog
from src.features.materialize_offline import DEFAULT_OFFLINE_PARQUET
from src.features.store import FEATURE_COLUMNS
from src.serving.inference_logger import DEFAULT_INFERENCE_LOG_PATH
from src.serving.model_loader import load_champion_model

logger = logging.getLogger(__name__)

DriftSource = Literal["iceberg", "inference-logs"]
DEFAULT_REPORT_DIR = Path("reports/drift")
MAX_HTML_REPORTS = 10

ICEBERG_MONITORING_QUERY = """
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
    churned,
    batch_id
FROM churn_snapshot
ORDER BY event_timestamp, entity_id
"""


def _load_iceberg_windows() -> tuple[pd.DataFrame, pd.DataFrame, str]:
    catalog = get_catalog()
    table = catalog.load_table(TABLE_ID)
    current = table.current_snapshot()
    if current is None:
        raise RuntimeError(f"Table {TABLE_ID} has no snapshots. Run seed_dataset first.")

    arrow_table = table.scan(snapshot_id=current.snapshot_id).to_arrow()
    con = duckdb.connect()
    try:
        con.execute("SET TimeZone = 'UTC'")
        con.register("churn_snapshot", arrow_table)
        df = con.execute(ICEBERG_MONITORING_QUERY).df()
    finally:
        con.close()

    df["event_timestamp"] = pd.to_datetime(df["event_timestamp"], utc=True)
    max_ts = df["event_timestamp"].max()
    reference_df = df[df["event_timestamp"] < max_ts].copy()
    current_df = df[df["event_timestamp"] == max_ts].copy()
    if reference_df.empty or current_df.empty:
        raise RuntimeError(f"Unable to split reference/current windows at max_ts={max_ts}")
    return reference_df, current_df, str(current.snapshot_id)


def _load_inference_log_windows() -> tuple[pd.DataFrame, pd.DataFrame, str]:
    parquet_path = Path(
        os.getenv("FEAST_OFFLINE_PARQUET_PATH", str(DEFAULT_OFFLINE_PARQUET))
    )
    if not parquet_path.exists():
        raise FileNotFoundError(f"Offline parquet not found: {parquet_path}")

    offline_df = pd.read_parquet(parquet_path)
    offline_df["event_timestamp"] = pd.to_datetime(offline_df["event_timestamp"], utc=True)
    max_ts = offline_df["event_timestamp"].max()
    reference_df = offline_df[offline_df["event_timestamp"] < max_ts].copy()

    log_path = Path(os.getenv("INFERENCE_LOG_PATH", str(DEFAULT_INFERENCE_LOG_PATH)))
    if not log_path.exists():
        raise FileNotFoundError(f"Inference log not found: {log_path}")

    current_df = pd.read_json(log_path, lines=True)
    if current_df.empty:
        raise RuntimeError(f"Inference log is empty: {log_path}")

    snapshot_id = (
        str(current_df["iceberg_snapshot_id"].iloc[-1])
        if "iceberg_snapshot_id" in current_df.columns
        else "unknown"
    )
    return reference_df, current_df, snapshot_id


def _prune_old_html_reports(report_dir: Path, max_reports: int = MAX_HTML_REPORTS) -> None:
    html_files = sorted(
        report_dir.glob("drift_*.html"),
        key=lambda path: path.stat().st_mtime,
        reverse=True,
    )
    for stale in html_files[max_reports:]:
        stale.unlink(missing_ok=True)


def check_drift(
    source: DriftSource = "iceberg",
    *,
    pvalue_threshold: float = 0.05,
    drift_share_threshold: float = 0.5,
    null_threshold: float = 0.10,
    min_roc_auc: float = 0.70,
    report_dir: Path | None = None,
) -> dict[str, object]:
    load_dotenv()

    if source == "iceberg":
        reference_df, current_df, snapshot_id = _load_iceberg_windows()
    else:
        reference_df, current_df, snapshot_id = _load_inference_log_windows()

    ref_features = reference_df[FEATURE_COLUMNS].astype(float)
    cur_features = current_df[FEATURE_COLUMNS].astype(float)

    report = Report(
        metrics=[
            DataDriftPreset(
                columns=FEATURE_COLUMNS,
                method="ks",
                threshold=pvalue_threshold,
                drift_share=drift_share_threshold,
            ),
            DataSummaryPreset(columns=FEATURE_COLUMNS),
        ],
        include_tests=True,
    )
    snapshot = report.run(current_data=cur_features, reference_data=ref_features)

    target_dir = report_dir or Path(os.getenv("DRIFT_REPORT_DIR", str(DEFAULT_REPORT_DIR)))
    target_dir.mkdir(parents=True, exist_ok=True)
    ts_slug = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    html_path = target_dir / f"drift_{source.replace('-', '_')}_{ts_slug}.html"
    snapshot.save_html(str(html_path))
    _prune_old_html_reports(target_dir)

    report_dict = snapshot.dict()
    drifted_count = 0
    drifted_share = 0.0
    feature_pvalues: dict[str, float] = {}

    for metric in report_dict.get("metrics", []):
        metric_name = str(metric.get("metric_name", ""))
        config = metric.get("config", {}) or {}
        value = metric.get("value")
        if metric_name.startswith("DriftedColumnsCount") and isinstance(value, dict):
            drifted_count = int(value.get("count", 0))
            drifted_share = round(float(value.get("share", 0.0)), 4)
        elif metric_name.startswith("ValueDrift") and "column" in config:
            col = str(config["column"])
            if col in FEATURE_COLUMNS and isinstance(value, (int, float)):
                feature_pvalues[col] = round(float(value), 6)

    drifted_features = [
        col for col, pval in feature_pvalues.items() if pval < pvalue_threshold
    ]
    covariate_drift_detected = drifted_share >= drift_share_threshold

    null_rates = {
        col: round(float(cur_features[col].isna().mean()), 4) for col in FEATURE_COLUMNS
    }
    null_drift_features = [
        col for col, rate in null_rates.items() if rate >= null_threshold
    ]
    null_drift_detected = len(null_drift_features) > 0

    current_roc_auc: float | None = None
    current_f1: float | None = None
    mean_predicted_prob: float | None = None
    model_version: str | None = None
    concept_drift_detected = False

    if source == "iceberg":
        loaded = load_champion_model()
        model_version = loaded.model_version
        y_true = current_df["churned"].astype(int)
        probs = loaded.model.predict_proba(cur_features)[:, 1]
        preds = (probs >= 0.5).astype(int)
        current_roc_auc = round(float(roc_auc_score(y_true, probs)), 4)
        current_f1 = round(float(f1_score(y_true, preds)), 4)
        mean_predicted_prob = round(float(probs.mean()), 4)
        concept_drift_detected = current_roc_auc < min_roc_auc
    elif "churn_probability" in current_df.columns:
        mean_predicted_prob = round(float(current_df["churn_probability"].mean()), 4)
        if "model_version" in current_df.columns:
            model_version = str(current_df["model_version"].iloc[-1])

    reasons: list[str] = []
    if covariate_drift_detected:
        reasons.append("covariate_drift")
    if null_drift_detected:
        reasons.append("null_drift")
    if concept_drift_detected:
        reasons.append("concept_drift")

    summary: dict[str, object] = {
        "checked_at": datetime.now(timezone.utc).isoformat(),
        "source": source,
        "iceberg_snapshot_id": snapshot_id,
        "model_version": model_version,
        "reference_rows": int(len(ref_features)),
        "current_rows": int(len(cur_features)),
        "drift_detected": len(reasons) > 0,
        "reasons": reasons,
        "covariate_drift_detected": covariate_drift_detected,
        "drifted_columns_count": drifted_count,
        "drifted_columns_share": drifted_share,
        "drifted_features": drifted_features,
        "feature_pvalues": feature_pvalues,
        "null_drift_detected": null_drift_detected,
        "null_drift_features": null_drift_features,
        "null_rates": null_rates,
        "concept_drift_detected": concept_drift_detected,
        "current_roc_auc": current_roc_auc,
        "current_f1": current_f1,
        "mean_predicted_prob": mean_predicted_prob,
        "html_report": str(html_path),
    }

    summary_path = target_dir / "latest_drift_summary.json"
    summary_path.write_text(json.dumps(summary, indent=2), encoding="utf-8")

    logger.info(
        "Drift check (%s): drift_detected=%s reasons=%s share=%.2f (%d/%d) null_features=%s roc_auc=%s html=%s",
        source,
        summary["drift_detected"],
        reasons,
        drifted_share,
        drifted_count,
        len(FEATURE_COLUMNS),
        null_drift_features,
        current_roc_auc,
        html_path,
    )
    return summary


def main() -> None:
    load_dotenv()
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    parser = argparse.ArgumentParser()
    parser.add_argument("--source", choices=["iceberg", "inference-logs"], default="iceberg")
    parser.add_argument("--pvalue-threshold", type=float, default=0.05)
    parser.add_argument("--drift-share", type=float, default=0.5)
    parser.add_argument("--null-threshold", type=float, default=0.10)
    parser.add_argument("--min-roc-auc", type=float, default=0.70)
    parser.add_argument("--fail-on-drift", action="store_true")
    args = parser.parse_args()

    summary = check_drift(
        source=args.source,
        pvalue_threshold=args.pvalue_threshold,
        drift_share_threshold=args.drift_share,
        null_threshold=args.null_threshold,
        min_roc_auc=args.min_roc_auc,
    )
    if args.fail_on_drift and summary["drift_detected"]:
        sys.exit(2)


if __name__ == "__main__":
    main()
