from __future__ import annotations

import json
import os
from typing import Any, Dict, Optional

import boto3

ACK_SCHEMA_VERSION = 1

def build_ack_payload(
    *,
    run_id: str,
    batch_id: int,
    status: str,
    lambda_receive_time_ms: float,
    lambda_ack_send_time_ms: float,
    record_count: int,
    s3_key: Optional[str] = None,
    twin_state_key: Optional[str] = None,
    error_type: Optional[str] = None,
    error_message: Optional[str] = None,
) -> Dict[str, Any]:
    return {
        "schema_version": ACK_SCHEMA_VERSION,
        "run_id": run_id,
        "batch_id": batch_id,
        "status": status,
        "lambda_receive_time_ms": lambda_receive_time_ms,
        "lambda_ack_send_time_ms": lambda_ack_send_time_ms,
        "record_count": record_count,
        "s3_key": s3_key,
        "twin_state_key": twin_state_key,
        "error_type": error_type,
        "error_message": error_message,
    }

def publish_ack(
    ack_payload: Dict[str, Any],
    *,
    topic_prefix: Optional[str] = None,
    client: Optional[Any] = None,
) -> Dict[str, Any]:
    prefix = (topic_prefix or os.environ.get("ACK_TOPIC_PREFIX", "cs450/adaptive-twin")).strip("/")
    topic = f"{prefix}/{ack_payload['run_id']}/acks"
    iot_client = client or boto3.client("iot-data")
    body = json.dumps(ack_payload, separators=(",", ":"), sort_keys=True).encode("utf-8")
    iot_client.publish(topic=topic, qos=1, payload=body)
    return {"status": "published", "topic": topic}
