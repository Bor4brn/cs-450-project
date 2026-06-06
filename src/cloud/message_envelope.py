from __future__ import annotations

import base64
from typing import Any, Dict, Optional

SCHEMA_VERSION = 1
SUPPORTED_MODES = {"static", "adaptive"}
SUPPORTED_NETWORKS = {"good", "medium", "poor", "changing", "aws"}
SUPPORTED_ENCODINGS = {"json", "avro"}
SUPPORTED_COMPRESSIONS = {"none", "zstd"}
SUPPORTED_TRAFFIC_LEVELS = {"custom", "low", "medium", "high"}

REQUIRED_FIELDS = {
    "schema_version",
    "run_id",
    "batch_id",
    "mode",
    "network_scenario",
    "profile",
    "encoding",
    "compression",
    "zstd_level",
    "batch_size",
    "edge_send_time_ms",
    "raw_json_size_bytes",
    "encoded_size_bytes",
    "compressed_size_bytes",
    "payload_b64",
}

class EnvelopeValidationError(ValueError):
    pass

def build_envelope(
    *,
    run_id: str,
    batch_id: int,
    mode: str,
    network_scenario: str,
    profile: str,
    encoding: str,
    compression: str,
    zstd_level: Optional[int],
    batch_size: int,
    edge_send_time_ms: float,
    raw_json_size_bytes: int,
    encoded_size_bytes: int,
    compressed_size_bytes: int,
    payload: bytes,
    traffic_level: str = "custom",
) -> Dict[str, Any]:
    envelope = {
        "schema_version": SCHEMA_VERSION,
        "run_id": run_id,
        "batch_id": batch_id,
        "mode": mode,
        "network_scenario": network_scenario,
        "profile": profile,
        "encoding": encoding,
        "compression": compression,
        "zstd_level": zstd_level,
        "batch_size": batch_size,
        "edge_send_time_ms": edge_send_time_ms,
        "traffic_level": traffic_level,
        "raw_json_size_bytes": raw_json_size_bytes,
        "encoded_size_bytes": encoded_size_bytes,
        "compressed_size_bytes": compressed_size_bytes,
        "payload_b64": base64.b64encode(payload).decode("ascii"),
    }
    validate_envelope(envelope)
    return envelope

def validate_envelope(envelope: Dict[str, Any]) -> None:
    missing = sorted(REQUIRED_FIELDS - set(envelope))
    if missing:
        raise EnvelopeValidationError(f"Missing required envelope field(s): {', '.join(missing)}")
    if envelope["schema_version"] != SCHEMA_VERSION:
        raise EnvelopeValidationError(f"Unsupported schema_version: {envelope['schema_version']}")
    if envelope["mode"] not in SUPPORTED_MODES:
        raise EnvelopeValidationError(f"Unsupported mode: {envelope['mode']}")
    if envelope["network_scenario"] not in SUPPORTED_NETWORKS:
        raise EnvelopeValidationError(f"Unsupported network_scenario: {envelope['network_scenario']}")
    if envelope["encoding"] not in SUPPORTED_ENCODINGS:
        raise EnvelopeValidationError(f"Unsupported encoding: {envelope['encoding']}")
    if envelope["compression"] not in SUPPORTED_COMPRESSIONS:
        raise EnvelopeValidationError(f"Unsupported compression: {envelope['compression']}")
    if envelope.get("traffic_level", "custom") not in SUPPORTED_TRAFFIC_LEVELS:
        raise EnvelopeValidationError(f"Unsupported traffic_level: {envelope['traffic_level']}")
    if envelope["compression"] == "none" and envelope["zstd_level"] is not None:
        raise EnvelopeValidationError("zstd_level must be null when compression is none")
    if envelope["compression"] == "zstd" and envelope["zstd_level"] is None:
        raise EnvelopeValidationError("zstd_level is required when compression is zstd")
    payload_from_envelope(envelope)

def payload_from_envelope(envelope: Dict[str, Any]) -> bytes:
    try:
        return base64.b64decode(envelope["payload_b64"], validate=True)
    except Exception as exc:
        raise EnvelopeValidationError("Invalid payload_b64") from exc
