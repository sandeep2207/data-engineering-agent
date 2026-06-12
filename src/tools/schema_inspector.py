"""
Schema Inspector — introspects Kafka topics and Parquet files
to provide field names and types to the agent before code generation.
"""

import json
import random
from datetime import datetime, timezone


MOCK_SCHEMAS = {
    "transactions": {
        "fields": [
            {"name": "transaction_id", "type": "string"},
            {"name": "card_id",        "type": "string"},
            {"name": "amount",         "type": "double"},
            {"name": "currency",       "type": "string"},
            {"name": "merchant",       "type": "string"},
            {"name": "country",        "type": "string"},
            {"name": "timestamp",      "type": "string (ISO 8601)"},
            {"name": "is_fraud",       "type": "boolean"},
        ],
        "sample": {
            "transaction_id": "txn_abc123",
            "card_id": "card_0042",
            "amount": 1250.00,
            "currency": "INR",
            "merchant": "Amazon",
            "country": "IN",
            "timestamp": "2026-06-12T10:30:00Z",
            "is_fraud": False,
        }
    },
    "user_events": {
        "fields": [
            {"name": "event_id",   "type": "string"},
            {"name": "user_id",    "type": "string"},
            {"name": "event_type", "type": "string"},
            {"name": "timestamp",  "type": "string (ISO 8601)"},
            {"name": "metadata",   "type": "object"},
        ],
        "sample": {
            "event_id": "evt_xyz789",
            "user_id": "user_1001",
            "event_type": "login",
            "timestamp": "2026-06-12T10:31:00Z",
            "metadata": {"ip": "192.168.1.1", "device": "mobile"},
        }
    },
    "orders": {
        "fields": [
            {"name": "order_id",     "type": "string"},
            {"name": "customer_id",  "type": "string"},
            {"name": "product_id",   "type": "string"},
            {"name": "quantity",     "type": "integer"},
            {"name": "total_amount", "type": "double"},
            {"name": "status",       "type": "string"},
            {"name": "created_at",   "type": "string (ISO 8601)"},
        ],
        "sample": {
            "order_id": "ord_001",
            "customer_id": "cust_555",
            "product_id": "prod_99",
            "quantity": 2,
            "total_amount": 3499.0,
            "status": "confirmed",
            "created_at": "2026-06-12T09:00:00Z",
        }
    }
}


def inspect_schema(source_type: str, source_name: str) -> dict:
    """
    Inspect schema for a given source.
    In production: connects to Schema Registry or reads Parquet metadata.
    In this demo: returns mock schemas for known topics.
    """
    topic_key = source_name.lower().replace("-", "_")

    if topic_key in MOCK_SCHEMAS:
        schema = MOCK_SCHEMAS[topic_key]
        return {
            "source_type": source_type,
            "source_name": source_name,
            "fields": schema["fields"],
            "sample_record": schema["sample"],
            "record_count_estimate": random.randint(10_000, 10_000_000),
            "inspected_at": datetime.now(timezone.utc).isoformat(),
        }

    # Generic fallback for unknown topics
    return {
        "source_type": source_type,
        "source_name": source_name,
        "fields": [
            {"name": "id",        "type": "string"},
            {"name": "value",     "type": "double"},
            {"name": "timestamp", "type": "string (ISO 8601)"},
        ],
        "sample_record": {
            "id": "sample_001",
            "value": 42.0,
            "timestamp": datetime.now(timezone.utc).isoformat(),
        },
        "note": f"Unknown topic '{source_name}' — returning generic schema. In production, connect to Schema Registry.",
        "inspected_at": datetime.now(timezone.utc).isoformat(),
    }
