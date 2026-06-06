from __future__ import annotations

import io
import json
from typing import Any, Dict, List

from fastavro import parse_schema, reader, writer

AVRO_SCHEMA = parse_schema({
    "type": "record",
    "name": "MotorSensorEvent",
    "fields": [
        {"name": "asset_id", "type": "string"},
        {"name": "seq", "type": "int"},
        {"name": "sensor_timestamp_ms", "type": "double"},
        {"name": "temperature", "type": "double"},
        {"name": "vibration", "type": "double"},
        {"name": "load", "type": "double"},
        {"name": "rpm", "type": "double"},
    ],
})

def encode_batch(events: List[Dict[str, Any]], encoding: str) -> bytes:
    if encoding == "json":
        return json.dumps(events, separators=(",", ":")).encode("utf-8")

    if encoding == "avro":
        buffer = io.BytesIO()
        writer(buffer, AVRO_SCHEMA, events)
        return buffer.getvalue()

    raise ValueError(f"Unsupported encoding: {encoding}")

def decode_batch(payload: bytes, encoding: str) -> List[Dict[str, Any]]:
    if encoding == "json":
        return json.loads(payload.decode("utf-8"))

    if encoding == "avro":
        buffer = io.BytesIO(payload)
        return list(reader(buffer))

    raise ValueError(f"Unsupported encoding: {encoding}")
