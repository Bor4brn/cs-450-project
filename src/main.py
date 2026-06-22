from __future__ import annotations

import argparse
import json
import os
import random
import tempfile
import time
import uuid
from datetime import datetime, timezone
from typing import List

import psutil

from src.cloud.aws_iot_publisher import AwsIotConfig, AwsIotPublisher
from src.cloud.message_envelope import build_envelope
from src.metrics.logger import BatchMetric, CsvMetricLogger
from src.policy.adaptive_policy import THRESHOLD_PRESETS, AdaptivePolicy, threshold_preset
from src.simulator.sensor_generator import MotorSensorGenerator
from src.transmission.batcher import make_batches
from src.transmission.compressor import compress, decompress
from src.transmission.encoder import decode_batch, encode_batch
from src.transmission.network import NETWORKS, condition_for_changing_scenario, transmit
from src.transmission.profiles import PROFILES, TransmissionProfile
from src.twin.digital_twin import DigitalTwinState

TRAFFIC_LEVEL_INTERVAL_MS = {
    "low": 100,
    "medium": 50,
    "high": 20,
}

def now_ms() -> float:
    return time.perf_counter() * 1000.0

def raw_json_size(events: List[dict]) -> int:
    return len(json.dumps(events, separators=(",", ":")).encode("utf-8"))

def throughput_bytes_per_second(payload_size_bytes: int, latency_ms: float) -> float:
    if payload_size_bytes <= 0 or latency_ms <= 0:
        return 0.0
    return payload_size_bytes / (latency_ms / 1000.0)

def interval_for_traffic_level(traffic_level: str, interval_ms: int) -> int:
    if traffic_level == "custom":
        return interval_ms
    try:
        return TRAFFIC_LEVEL_INTERVAL_MS[traffic_level]
    except KeyError as exc:
        raise ValueError(f"Unsupported traffic_level: {traffic_level}") from exc

def run_experiment(
    mode: str,
    profile_name: str,
    network_name: str,
    duration_seconds: int,
    interval_ms: int,
    results_path: str,
    transport: str = "local",
    aws_publisher: AwsIotPublisher | None = None,
    traffic_level: str = "custom",
    adaptive_threshold_preset: str = "local",
) -> None:
    run_id = str(uuid.uuid4())[:8]
    rng = random.Random(123)
    generator = MotorSensorGenerator(seed=42)
    twin = DigitalTwinState()
    logger = CsvMetricLogger(results_path)
    adaptive_policy = AdaptivePolicy(
        cooldown_seconds=5.0,
        thresholds=threshold_preset(adaptive_threshold_preset),
    )
    effective_interval_ms = interval_for_traffic_level(traffic_level, interval_ms)

    start = time.time()
    batch_id = 0

    current_profile: TransmissionProfile = PROFILES[profile_name] if mode == "static" else PROFILES["P0_GOOD"]

    print(f"Run id: {run_id}")
    print(f"Mode: {mode}")
    print(f"Transport: {transport}")
    print(f"Adaptive thresholds: {adaptive_threshold_preset}")
    print(f"Results: {results_path}")

    while time.time() - start < duration_seconds:
        if mode == "adaptive":
            current_profile = adaptive_policy.choose_profile()

        event_stream = generator.stream(interval_ms=effective_interval_ms)
        batch = next(make_batches(event_stream, current_profile.batch_size))

        elapsed = time.time() - start
        if network_name == "changing":
            condition = condition_for_changing_scenario(elapsed)
        else:
            condition = NETWORKS[network_name]

        json_size = raw_json_size(batch)

        t0 = now_ms()
        encoded = encode_batch(batch, current_profile.encoding)
        encode_time = now_ms() - t0

        t0 = now_ms()
        compressed = compress(encoded, current_profile.compression, current_profile.zstd_level)
        compress_time = now_ms() - t0

        edge_send_time_ms = time.time() * 1000.0
        publish_status = "not_applicable"
        publish_latency_ms = 0.0
        publish_attempt_count = 0
        publish_throughput = 0.0
        ack_status = "not_applicable"
        cloud_ack_latency_ms = 0.0
        lambda_ack_send_time_ms = 0.0
        simulated_latency = 0.0
        delivered = False
        edge_cpu_load_percent = 0.0
        avg_lag = 0.0
        max_lag = 0.0
        decode_time = 0.0

        if transport == "aws-iot":
            if aws_publisher is None:
                raise ValueError("aws_publisher is required when transport is aws-iot")
            envelope = build_envelope(
                run_id=run_id,
                batch_id=batch_id,
                mode=mode,
                network_scenario="aws" if network_name != "changing" else "changing",
                profile=current_profile.name,
                encoding=current_profile.encoding,
                compression=current_profile.compression,
                zstd_level=current_profile.zstd_level,
                batch_size=len(batch),
                edge_send_time_ms=edge_send_time_ms,
                traffic_level=traffic_level,
                raw_json_size_bytes=json_size,
                encoded_size_bytes=len(encoded),
                compressed_size_bytes=len(compressed),
                payload=compressed,
            )
            publish_result = aws_publisher.publish_envelope(envelope)
            publish_status = publish_result.publish_status
            publish_latency_ms = publish_result.publish_latency_ms
            publish_attempt_count = publish_result.publish_attempt_count
            publish_throughput = publish_result.effective_publish_throughput_bytes_per_second
            ack_status = publish_result.ack_status
            cloud_ack_latency_ms = publish_result.cloud_ack_latency_ms
            lambda_ack_send_time_ms = publish_result.lambda_ack_send_time_ms
            delivered = publish_status == "success" and ack_status == "success"
            edge_cpu_load_percent = psutil.cpu_percent(interval=None)
            policy_latency_ms = cloud_ack_latency_ms
            if ack_status == "timeout":
                policy_latency_ms = aws_publisher.config.ack_timeout_seconds * 1000.0
            elif ack_status == "not_applicable":
                policy_latency_ms = publish_latency_ms
            adaptive_policy.observe(
                policy_latency_ms,
                delivered,
                throughput_bps=publish_throughput,
                cpu_load_percent=edge_cpu_load_percent,
            )
        else:
            delivered, simulated_latency = transmit(compressed, condition, rng)
            if delivered:
                publish_throughput = throughput_bytes_per_second(len(compressed), simulated_latency)

            if delivered:
                t0 = now_ms()
                decoded_payload = decompress(compressed, current_profile.compression)
                decoded_batch = decode_batch(decoded_payload, current_profile.encoding)
                decode_time = now_ms() - t0
                _, avg_lag, max_lag = twin.update_from_events(decoded_batch)

            edge_cpu_load_percent = psutil.cpu_percent(interval=None)
            adaptive_policy.observe(
                simulated_latency,
                delivered,
                throughput_bps=publish_throughput,
                cpu_load_percent=edge_cpu_load_percent,
            )

        metric = BatchMetric(
            run_id=run_id,
            mode=mode,
            network=condition.name if network_name == "changing" else network_name,
            traffic_level=traffic_level,
            profile=current_profile.name,
            batch_id=batch_id,
            batch_size=len(batch),
            delivered=delivered,
            encoding=current_profile.encoding,
            compression=current_profile.compression,
            zstd_level=current_profile.zstd_level,
            raw_json_size_bytes=json_size,
            encoded_size_bytes=len(encoded),
            compressed_size_bytes=len(compressed),
            encode_time_ms=round(encode_time, 4),
            compress_time_ms=round(compress_time, 4),
            simulated_network_latency_ms=round(simulated_latency, 2),
            publish_status=publish_status,
            publish_latency_ms=publish_latency_ms,
            publish_attempt_count=publish_attempt_count,
            effective_publish_throughput_bytes_per_second=publish_throughput,
            ack_status=ack_status,
            cloud_ack_latency_ms=round(cloud_ack_latency_ms, 4),
            lambda_ack_send_time_ms=round(lambda_ack_send_time_ms, 4),
            edge_cpu_load_percent=round(edge_cpu_load_percent, 2),
            decode_time_ms=round(decode_time, 4),
            avg_freshness_lag_ms=round(avg_lag, 2),
            max_freshness_lag_ms=round(max_lag, 2),
            compression_ratio_vs_json=round(len(compressed) / json_size, 4) if json_size else 0.0,
        )
        logger.write(metric)

        status = "OK" if delivered else "DROPPED"
        transport_status = publish_status if transport == "aws-iot" else condition.name
        print(
            f"batch={batch_id:03d} network={transport_status:<14} profile={current_profile.name:<16} "
            f"size={len(compressed):>5}B lag={avg_lag:>7.1f}ms {status}"
        )
        batch_id += 1

    print("\nDone. Open results/metrics.csv and build tables/graphs from it.")

def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--mode", choices=["static", "adaptive"], default="static")
    parser.add_argument("--profile", choices=list(PROFILES.keys()), default="json_none_small")
    parser.add_argument("--network", choices=["good", "medium", "poor", "changing"], default="good")
    parser.add_argument("--transport", choices=["local", "aws-iot"], default="local")
    parser.add_argument("--aws-iot-endpoint")
    parser.add_argument("--aws-iot-cert")
    parser.add_argument("--aws-iot-key")
    parser.add_argument("--aws-iot-root-ca")
    parser.add_argument("--aws-iot-client-id")
    parser.add_argument("--aws-iot-topic-prefix", default="cs450/adaptive-twin")
    parser.add_argument("--aws-region", default="us-east-1")
    parser.add_argument("--publish-timeout-seconds", type=float, default=5.0)
    parser.add_argument("--ack-timeout-seconds", type=float, default=5.0)
    parser.add_argument("--duration", type=int, default=30)
    parser.add_argument("--interval-ms", type=int, default=50)
    parser.add_argument("--traffic-level", choices=["custom", "low", "medium", "high"], default="custom")
    parser.add_argument("--adaptive-threshold-preset", choices=list(THRESHOLD_PRESETS.keys()), default="local")
    parser.add_argument("--results", default="results/metrics.csv")
    parser.add_argument("--run-manifest", default=None, help="Path to write a JSON run manifest")
    return parser.parse_args()

def _write_manifest_atomic(manifest: dict, path: str) -> None:
    """Write manifest atomically using temp file + os.replace."""
    dir_name = os.path.dirname(path) or "."
    fd, tmp_path = tempfile.mkstemp(dir=dir_name, suffix=".tmp")
    try:
        with os.fdopen(fd, "w") as f:
            json.dump(manifest, f, indent=2)
            f.write("\n")
        os.replace(tmp_path, path)
    except BaseException:
        os.unlink(tmp_path)
        raise

def _build_initial_manifest(args: argparse.Namespace) -> dict:
    """Build the initial manifest with status='running'."""
    return {
        "schema_version": "1",
        "run_id": uuid.uuid4().hex,
        "status": "running",
        "started_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
        "mode": args.mode,
        "profile": args.profile,
        "network": args.network,
        "transport": args.transport,
        "duration": args.duration,
        "interval_ms": args.interval_ms,
        "traffic_level": args.traffic_level,
        "adaptive_threshold_preset": args.adaptive_threshold_preset,
        "results_path": args.results,
    }


def build_aws_iot_config(args: argparse.Namespace) -> AwsIotConfig:
    return AwsIotConfig(
        endpoint=args.aws_iot_endpoint or os.environ.get("AWS_IOT_ENDPOINT", ""),
        cert_path=args.aws_iot_cert or os.environ.get("AWS_IOT_CERT", ""),
        private_key_path=args.aws_iot_key or os.environ.get("AWS_IOT_KEY", ""),
        root_ca_path=args.aws_iot_root_ca or os.environ.get("AWS_IOT_ROOT_CA", ""),
        client_id=args.aws_iot_client_id or os.environ.get("AWS_IOT_CLIENT_ID", f"cs450-edge-{uuid.uuid4().hex[:8]}"),
        topic_prefix=args.aws_iot_topic_prefix,
        region=args.aws_region,
        publish_timeout_seconds=args.publish_timeout_seconds,
        ack_timeout_seconds=args.ack_timeout_seconds,
    )


def _update_manifest(manifest_path: str, status: str, duration: float, error_type: str = None, error_message: str = None) -> None:
    """Update an existing manifest on disk with new status and metadata."""
    data = json.load(open(manifest_path))
    data["status"] = status
    data["duration"] = round(duration, 3)
    data["completed_at"] = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
    if error_type is not None:
        data["error_type"] = error_type
    if error_message is not None:
        data["error_message"] = error_message
    _write_manifest_atomic(data, manifest_path)


if __name__ == "__main__":
    args = parse_args()

    manifest_path = getattr(args, "run_manifest", None)
    if manifest_path is not None:
        # Write initial running-state manifest (atomic replace handles stale files).
        _write_manifest_atomic(_build_initial_manifest(args), manifest_path)

    start_time = time.time()
    try:
        publisher = AwsIotPublisher(build_aws_iot_config(args)) if args.transport == "aws-iot" else None
        run_experiment(
            mode=args.mode,
            profile_name=args.profile,
            network_name=args.network,
            duration_seconds=args.duration,
            interval_ms=args.interval_ms,
            results_path=args.results,
            transport=args.transport,
            aws_publisher=publisher,
            traffic_level=args.traffic_level,
            adaptive_threshold_preset=args.adaptive_threshold_preset,
        )

    except BaseException as exc:
        if manifest_path and os.path.exists(manifest_path):
            duration = time.time() - start_time
            _update_manifest(
                manifest_path, "failed", duration,
                error_type=type(exc).__name__,
                error_message=str(exc),
            )
        raise

    if manifest_path:
        duration = time.time() - start_time
        _update_manifest(manifest_path, "completed", duration)
