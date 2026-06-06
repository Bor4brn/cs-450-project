from __future__ import annotations

import json
import os
import time
from typing import Any, Dict, Iterable, List

from src.cloud.lambda_ack import build_ack_payload, publish_ack
from src.cloud.message_envelope import EnvelopeValidationError, payload_from_envelope, validate_envelope
from src.cloud.s3_writer import S3Writer
from src.transmission.compressor import decompress
from src.transmission.encoder import decode_batch

def epoch_ms() -> float:
    return time.time() * 1000.0

def writer_from_env() -> S3Writer:
    return S3Writer(
        bucket=os.environ["OUTPUT_BUCKET"],
        normalized_prefix=os.environ.get("NORMALIZED_PREFIX", "cs450/normalized"),
        error_prefix=os.environ.get("ERROR_PREFIX", "cs450/errors"),
        twin_state_prefix=os.environ.get("TWIN_STATE_PREFIX", "cs450/twin-state"),
    )

def handler(event: Dict[str, Any], context: Any) -> Dict[str, Any]:
    receive_time_ms = epoch_ms()
    writer = writer_from_env()
    envelope = _extract_envelope(event)

    try:
        validate_envelope(envelope)
        decode_start = time.perf_counter()
        decoded_payload = decompress(payload_from_envelope(envelope), envelope["compression"])
        events = decode_batch(decoded_payload, envelope["encoding"])
        decode_time_ms = (time.perf_counter() - decode_start) * 1000.0
        records = list(_normalized_records(envelope, events, receive_time_ms, decode_time_ms))
        write_result = writer.write_normalized_records(envelope, records)
        twin_write_result = writer.update_twin_state(envelope, events, receive_time_ms)
        ack_payload = build_ack_payload(
            run_id=envelope["run_id"],
            batch_id=envelope["batch_id"],
            status="ok",
            lambda_receive_time_ms=receive_time_ms,
            lambda_ack_send_time_ms=epoch_ms(),
            record_count=len(records),
            s3_key=getattr(write_result, "key", None),
            twin_state_key=getattr(twin_write_result, "key", None),
        )
        ack_status = _try_publish_ack(ack_payload)
        return {
            "status": "ok",
            "record_count": len(records),
            "s3_key": getattr(write_result, "key", None),
            "twin_state_key": getattr(twin_write_result, "key", None),
            "ack_status": ack_status,
        }
    except EnvelopeValidationError as exc:
        ack_status = _try_publish_error_ack(envelope, receive_time_ms, "validation", str(exc))
        writer.write_error(_error_record("validation", str(exc), receive_time_ms, envelope, event))
        return {"status": "error", "error_type": "validation", "ack_status": ack_status}
    except Exception as exc:
        error_type = _classify_error(exc)
        ack_status = _try_publish_error_ack(envelope, receive_time_ms, error_type, str(exc))
        writer.write_error(_error_record(error_type, str(exc), receive_time_ms, envelope, event))
        return {"status": "error", "error_type": error_type, "ack_status": ack_status}

def _extract_envelope(event: Dict[str, Any]) -> Dict[str, Any]:
    if "payload" in event and isinstance(event["payload"], str):
        return json.loads(event["payload"])
    return event

def _normalized_records(
    envelope: Dict[str, Any],
    events: List[Dict[str, Any]],
    receive_time_ms: float,
    decode_time_ms: float,
) -> Iterable[Dict[str, Any]]:
    gap_count = _within_batch_gap_count(events)
    for index, sensor_event in enumerate(events):
        yield {
            "schema_version": 1,
            "run_id": envelope["run_id"],
            "batch_id": envelope["batch_id"],
            "event_index": index,
            "mode": envelope["mode"],
            "network_scenario": envelope["network_scenario"],
            "traffic_level": envelope.get("traffic_level", "custom"),
            "profile": envelope["profile"],
            "encoding": envelope["encoding"],
            "compression": envelope["compression"],
            "zstd_level": envelope["zstd_level"],
            "asset_id": sensor_event["asset_id"],
            "seq": sensor_event["seq"],
            "sensor_timestamp_ms": sensor_event["sensor_timestamp_ms"],
            "edge_send_time_ms": envelope["edge_send_time_ms"],
            "lambda_receive_time_ms": receive_time_ms,
            "freshness_lag_ms": round(receive_time_ms - sensor_event["sensor_timestamp_ms"], 4),
            "temperature": sensor_event["temperature"],
            "vibration": sensor_event["vibration"],
            "load": sensor_event["load"],
            "rpm": sensor_event["rpm"],
            "raw_json_size_bytes": envelope["raw_json_size_bytes"],
            "encoded_size_bytes": envelope["encoded_size_bytes"],
            "compressed_size_bytes": envelope["compressed_size_bytes"],
            "batch_size": envelope["batch_size"],
            "within_batch_sequence_gap_count": gap_count,
            "decode_time_ms": round(decode_time_ms, 4),
        }

def _within_batch_gap_count(events: List[Dict[str, Any]]) -> int:
    by_asset: Dict[str, List[int]] = {}
    for event in events:
        by_asset.setdefault(event["asset_id"], []).append(int(event["seq"]))
    gaps = 0
    for seqs in by_asset.values():
        ordered = sorted(seqs)
        for previous, current in zip(ordered, ordered[1:]):
            gaps += max(0, current - previous - 1)
    return gaps

def _error_record(
    error_type: str,
    message: str,
    receive_time_ms: float,
    envelope: Dict[str, Any],
    raw_event: Dict[str, Any],
) -> Dict[str, Any]:
    return {
        "schema_version": 1,
        "error_type": error_type,
        "error_message": message,
        "run_id": envelope.get("run_id"),
        "batch_id": envelope.get("batch_id"),
        "profile": envelope.get("profile"),
        "lambda_receive_time_ms": receive_time_ms,
        "envelope_metadata": {key: value for key, value in envelope.items() if key != "payload_b64"},
        "raw_event": raw_event,
    }

def _classify_error(exc: Exception) -> str:
    name = exc.__class__.__name__.lower()
    if "zstd" in name or "decompress" in name:
        return "decompress"
    if isinstance(exc, (json.JSONDecodeError, ValueError, KeyError)):
        return "decode"
    return "unknown"

def _try_publish_ack(ack_payload: Dict[str, Any]) -> str:
    try:
        publish_ack(ack_payload)
        return "published"
    except Exception:
        return "failed"

def _try_publish_error_ack(
    envelope: Dict[str, Any],
    receive_time_ms: float,
    error_type: str,
    message: str,
) -> str:
    run_id = envelope.get("run_id")
    batch_id = envelope.get("batch_id")
    if run_id is None or batch_id is None:
        return "not_available"
    ack_payload = build_ack_payload(
        run_id=run_id,
        batch_id=batch_id,
        status="error",
        lambda_receive_time_ms=receive_time_ms,
        lambda_ack_send_time_ms=epoch_ms(),
        record_count=0,
        error_type=error_type,
        error_message=message,
    )
    return _try_publish_ack(ack_payload)
