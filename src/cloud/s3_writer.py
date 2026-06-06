from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Dict, Iterable, List, Optional

import boto3
from botocore.exceptions import ClientError

@dataclass(frozen=True)
class S3WriteResult:
    bucket: str
    key: str

class S3Writer:
    def __init__(
        self,
        bucket: str,
        normalized_prefix: str,
        error_prefix: str,
        client: Optional[Any] = None,
        twin_state_prefix: str = "cs450/twin-state",
    ) -> None:
        self.bucket = bucket
        self.normalized_prefix = normalized_prefix.strip("/")
        self.error_prefix = error_prefix.strip("/")
        self.twin_state_prefix = twin_state_prefix.strip("/")
        self.client = client or boto3.client("s3")

    def write_normalized_records(self, envelope: Dict[str, Any], records: Iterable[Dict[str, Any]]) -> S3WriteResult:
        key = self.normalized_key(envelope)
        body = "\n".join(json.dumps(record, separators=(",", ":"), sort_keys=True) for record in records) + "\n"
        self.client.put_object(Bucket=self.bucket, Key=key, Body=body.encode("utf-8"), ContentType="application/jsonl")
        return S3WriteResult(self.bucket, key)

    def write_error(self, error_record: Dict[str, Any]) -> S3WriteResult:
        key = self.error_key(error_record)
        body = json.dumps(error_record, separators=(",", ":"), sort_keys=True).encode("utf-8")
        self.client.put_object(Bucket=self.bucket, Key=key, Body=body, ContentType="application/json")
        return S3WriteResult(self.bucket, key)

    def update_twin_state(
        self,
        envelope: Dict[str, Any],
        events: List[Dict[str, Any]],
        receive_time_ms: float,
    ) -> S3WriteResult:
        key = self.twin_state_key(envelope)
        state = self._read_twin_state(key) or _initial_twin_state(envelope)
        state = _merge_twin_state(state, envelope, events, receive_time_ms)
        body = json.dumps(state, separators=(",", ":"), sort_keys=True).encode("utf-8")
        self.client.put_object(Bucket=self.bucket, Key=key, Body=body, ContentType="application/json")
        return S3WriteResult(self.bucket, key)

    def normalized_key(self, envelope: Dict[str, Any]) -> str:
        date = _date_from_ms(envelope["edge_send_time_ms"])
        return (
            f"{self.normalized_prefix}/date={date}/run_id={envelope['run_id']}/"
            f"profile={envelope['profile']}/batch-{int(envelope['batch_id']):06d}.jsonl"
        )

    def twin_state_key(self, envelope: Dict[str, Any]) -> str:
        return f"{self.twin_state_prefix}/run_id={envelope['run_id']}/state.json"

    def error_key(self, error_record: Dict[str, Any]) -> str:
        receive_ms = error_record["lambda_receive_time_ms"]
        date = _date_from_ms(receive_ms)
        run_id = error_record.get("run_id") or "unknown"
        batch_id = error_record.get("batch_id")
        batch_part = f"batch-{int(batch_id):06d}" if batch_id is not None else "batch-unknown"
        return f"{self.error_prefix}/date={date}/run_id={run_id}/{batch_part}.json"

    def _read_twin_state(self, key: str) -> Optional[Dict[str, Any]]:
        try:
            response = self.client.get_object(Bucket=self.bucket, Key=key)
        except ClientError as exc:
            error_code = exc.response.get("Error", {}).get("Code")
            if error_code in {"NoSuchKey", "404", "NotFound"}:
                return None
            raise

        body = response["Body"].read()
        return json.loads(body.decode("utf-8"))

def _initial_twin_state(envelope: Dict[str, Any]) -> Dict[str, Any]:
    return {
        "schema_version": 1,
        "run_id": envelope["run_id"],
        "asset_count": 0,
        "assets": {},
    }

def _merge_twin_state(
    state: Dict[str, Any],
    envelope: Dict[str, Any],
    events: List[Dict[str, Any]],
    receive_time_ms: float,
) -> Dict[str, Any]:
    assets = dict(state.get("assets") or {})

    for event in events:
        asset_id = event["asset_id"]
        previous = assets.get(asset_id)
        current_seq = int(event["seq"])
        if previous is not None and int(previous.get("seq", -1)) > current_seq:
            continue

        freshness_lag_ms = receive_time_ms - float(event["sensor_timestamp_ms"])
        assets[asset_id] = {
            "asset_id": asset_id,
            "seq": current_seq,
            "temperature": event["temperature"],
            "vibration": event["vibration"],
            "load": event["load"],
            "rpm": event["rpm"],
            "last_sensor_timestamp_ms": event["sensor_timestamp_ms"],
            "last_receive_time_ms": receive_time_ms,
            "freshness_lag_ms": round(freshness_lag_ms, 4),
            "source_batch_id": envelope["batch_id"],
            "source_profile": envelope["profile"],
        }

    state.update(
        {
            "schema_version": 1,
            "run_id": envelope["run_id"],
            "last_batch_id": envelope["batch_id"],
            "last_mode": envelope["mode"],
            "last_network_scenario": envelope["network_scenario"],
            "last_traffic_level": envelope.get("traffic_level", "custom"),
            "last_profile": envelope["profile"],
            "updated_at_ms": receive_time_ms,
            "asset_count": len(assets),
            "assets": assets,
        }
    )
    return state

def _date_from_ms(timestamp_ms: float) -> str:
    return datetime.fromtimestamp(timestamp_ms / 1000.0, tz=timezone.utc).strftime("%Y-%m-%d")
