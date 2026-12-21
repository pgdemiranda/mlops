from datetime import timedelta

from feast import Entity, FeatureView, Field, FileSource
from feast.types import Float64, Int64
from feast.value_type import ValueType

customer = Entity(
    name="customer",
    join_keys=["entity_id"],
    value_type=ValueType.INT64,
    description="Identificador unico do cliente na base de churn.",
)

customer_churn_source = FileSource(
    name="customer_churn_source",
    path="data/customer_churn_features.parquet",
    timestamp_field="event_timestamp",
    created_timestamp_column="created_timestamp",
)

customer_churn_features = FeatureView(
    name="customer_churn_features",
    entities=[customer],
    ttl=timedelta(days=365),
    schema=[
        Field(name="tx_count_30d", dtype=Int64),
        Field(name="avg_ticket_30d", dtype=Float64),
        Field(name="days_since_last_tx", dtype=Float64),
        Field(name="support_tickets_30d", dtype=Int64),
        Field(name="tenure_days", dtype=Int64),
        Field(name="spend_30d", dtype=Float64),
        Field(name="tickets_per_tx", dtype=Float64),
    ],
    online=True,
    source=customer_churn_source,
)
