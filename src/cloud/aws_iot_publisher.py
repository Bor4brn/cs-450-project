from __future__ import annotations

import json
import os
import threading
import time
from dataclasses import dataclass
from typing import Any, Callable, Dict, Optional

from awscrt import mqtt
from awsiot import mqtt_connection_builder

@dataclass(frozen=True)
class AwsIotConfig:
    endpoint: str
    cert_path: str
    private_key_path: str
    root_ca_path: str
    client_id: str
    topic_prefix: str
    region: str
    port: int = 8883
    publish_timeout_seconds: float = 5.0
    ack_timeout_seconds: float = 5.0

@dataclass(frozen=True)
class PublishResult:
    publish_status: str
    publish_latency_ms: float
    publish_attempt_count: int
    effective_publish_throughput_bytes_per_second: float
    ack_status: str = "not_applicable"
    cloud_ack_latency_ms: float = 0.0
    lambda_ack_send_time_ms: float = 0.0
    ack_payload: Optional[Dict[str, Any]] = None

    @classmethod
    def config_error(cls) -> "PublishResult":
        return cls("config_error", 0.0, 0, 0.0, ack_status="config_error")

class AwsIotPublisher:
    def __init__(
        self,
        config: AwsIotConfig,
        client_factory: Optional[Callable[[AwsIotConfig], Any]] = None,
    ) -> None:
        self.config = config
        self.client_factory = client_factory or _default_client_factory
        self._client = None
        self._subscribed_ack_runs = set()
        self._ack_waiters: Dict[tuple[str, int], Dict[str, Any]] = {}
        self._ack_lock = threading.Lock()

    def validate_config(self) -> None:
        missing = []
        for name in (
            "endpoint",
            "cert_path",
            "private_key_path",
            "root_ca_path",
            "client_id",
            "topic_prefix",
            "region",
        ):
            if not getattr(self.config, name):
                missing.append(name)
        for path_field in ("cert_path", "private_key_path", "root_ca_path"):
            path = getattr(self.config, path_field)
            if path and not os.path.exists(path):
                missing.append(path_field)
        if missing:
            raise ValueError(f"Invalid AWS IoT configuration: {', '.join(sorted(set(missing)))}")

    def publish_envelope(self, envelope: Dict[str, Any]) -> PublishResult:
        try:
            self.validate_config()
        except ValueError:
            return PublishResult.config_error()

        payload = json.dumps(envelope, separators=(",", ":")).encode("utf-8")
        topic = f"{self.config.topic_prefix.rstrip('/')}/{envelope['run_id']}/batches"
        start = time.perf_counter()
        attempts = 0
        final_status = "failed"
        ack_key: tuple[str, int] | None = None

        try:
            self._ensure_ack_subscription(envelope["run_id"])
            ack_key, ack_waiter = self._prepare_ack_waiter(envelope)
        except Exception:
            elapsed_ms = (time.perf_counter() - start) * 1000.0
            return PublishResult("failed", round(elapsed_ms, 4), attempts, 0.0)

        try:
            for _ in range(2):
                attempts += 1
                try:
                    client = self._get_client()
                    publish_result = client.publish(topic=topic, payload=payload, qos=mqtt.QoS.AT_LEAST_ONCE)
                    future = publish_result[0] if isinstance(publish_result, tuple) else publish_result
                    _future_result_with_deadline(future, self.config.publish_timeout_seconds)
                    elapsed_ms = (time.perf_counter() - start) * 1000.0
                    throughput = _throughput(envelope.get("compressed_size_bytes", 0), elapsed_ms)
                    ack_status, cloud_ack_latency_ms, lambda_ack_send_time_ms, ack_payload = self._wait_for_ack(
                        ack_waiter,
                        envelope,
                    )
                    return PublishResult(
                        "success",
                        round(elapsed_ms, 4),
                        attempts,
                        throughput,
                        ack_status=ack_status,
                        cloud_ack_latency_ms=cloud_ack_latency_ms,
                        lambda_ack_send_time_ms=lambda_ack_send_time_ms,
                        ack_payload=ack_payload,
                    )
                except TimeoutError:
                    final_status = "timeout"
                except Exception:
                    final_status = "failed"
        finally:
            if ack_key is not None:
                self._clear_ack_waiter(ack_key)

        elapsed_ms = (time.perf_counter() - start) * 1000.0
        return PublishResult(final_status, round(elapsed_ms, 4), attempts, 0.0)

    def _get_client(self) -> Any:
        if self._client is None:
            self._client = self.client_factory(self.config)
        return self._client

    def _ack_topic(self, run_id: str) -> str:
        return f"{self.config.topic_prefix.rstrip('/')}/{run_id}/acks"

    def _ensure_ack_subscription(self, run_id: str) -> None:
        if run_id in self._subscribed_ack_runs:
            return
        client = self._get_client()
        subscribe_result = client.subscribe(
            topic=self._ack_topic(run_id),
            qos=mqtt.QoS.AT_LEAST_ONCE,
            callback=self._on_ack_message,
        )
        future = subscribe_result[0] if isinstance(subscribe_result, tuple) else subscribe_result
        _future_result_with_deadline(future, self.config.publish_timeout_seconds)
        self._subscribed_ack_runs.add(run_id)

    def _on_ack_message(self, topic, payload, dup=False, qos=None, retain=False, **kwargs) -> None:
        try:
            ack_payload = json.loads(payload.decode("utf-8") if isinstance(payload, bytes) else payload)
        except Exception:
            return

        key = (ack_payload.get("run_id"), ack_payload.get("batch_id"))
        with self._ack_lock:
            waiter = self._ack_waiters.get(key)
        if waiter is None:
            return

        waiter["payload"] = ack_payload
        waiter["received_epoch_ms"] = time.time() * 1000.0
        waiter["event"].set()

    def _prepare_ack_waiter(self, envelope: Dict[str, Any]) -> tuple[tuple[str, int], Dict[str, Any]]:
        key = (envelope["run_id"], envelope["batch_id"])
        waiter = {"event": threading.Event(), "payload": None, "received_epoch_ms": 0.0}
        with self._ack_lock:
            self._ack_waiters[key] = waiter
        return key, waiter

    def _wait_for_ack(
        self,
        waiter: Dict[str, Any],
        envelope: Dict[str, Any],
    ) -> tuple[str, float, float, Optional[Dict[str, Any]]]:
        matched = waiter["event"].wait(timeout=self.config.ack_timeout_seconds)
        if not matched:
            return "timeout", round(self.config.ack_timeout_seconds * 1000.0, 4), 0.0, None

        ack_payload = waiter["payload"]
        latency_ms = max(0.0, waiter["received_epoch_ms"] - float(envelope["edge_send_time_ms"]))
        ack_status = "success" if ack_payload.get("status") == "ok" else "error"
        lambda_ack_send_time_ms = float(ack_payload.get("lambda_ack_send_time_ms") or 0.0)
        return ack_status, round(latency_ms, 4), lambda_ack_send_time_ms, ack_payload

    def _clear_ack_waiter(self, key: tuple[str, int]) -> None:
        with self._ack_lock:
            self._ack_waiters.pop(key, None)

def _throughput(compressed_size_bytes: int, elapsed_ms: float) -> float:
    if compressed_size_bytes <= 0 or elapsed_ms <= 0:
        return 0.0
    return round(compressed_size_bytes / (elapsed_ms / 1000.0), 4)

def _future_result_with_deadline(future: Any, timeout_seconds: float) -> Any:
    result: Dict[str, Any] = {}

    def wait_for_result() -> None:
        try:
            result["value"] = future.result(timeout=timeout_seconds)
        except BaseException as exc:
            result["error"] = exc

    waiter = threading.Thread(target=wait_for_result, daemon=True)
    waiter.start()
    waiter.join(timeout=max(0.0, timeout_seconds))
    if waiter.is_alive():
        raise TimeoutError(f"AWS IoT operation timed out after {timeout_seconds} seconds")
    if "error" in result:
        raise result["error"]
    return result.get("value")

def _default_client_factory(config: AwsIotConfig) -> Any:
    connection = mqtt_connection_builder.mtls_from_path(
        endpoint=config.endpoint,
        port=config.port,
        cert_filepath=config.cert_path,
        pri_key_filepath=config.private_key_path,
        ca_filepath=config.root_ca_path,
        client_id=config.client_id,
        clean_session=False,
        keep_alive_secs=30,
    )
    _future_result_with_deadline(connection.connect(), config.publish_timeout_seconds)
    return connection
