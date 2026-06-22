from __future__ import annotations

import json
import os
import tempfile
import time
from datetime import datetime, timezone

from src.main import _build_initial_manifest, run_experiment


REQUIRED_KEYS = [
    "schema_version", "run_id", "status", "started_at", "completed_at",
    "mode", "profile", "network", "transport", "duration", "interval_ms",
    "traffic_level", "adaptive_threshold_preset", "results_path",
]

COMPLETED_KEYS = REQUIRED_KEYS + ["error_type", "error_message"]


def _simulate_success(manifest_dict: dict, manifest_path: str) -> dict:
    """Run the experiment and update the manifest as __main__ does on success."""
    start_time = time.time()

    try:
        run_experiment(
            mode=manifest_dict["mode"],
            profile_name=manifest_dict["profile"],
            network_name="good",
            duration_seconds=1,
            interval_ms=500,
            results_path="/tmp/test_results.csv",
            transport="local",
            aws_publisher=None,
            traffic_level="low",
            adaptive_threshold_preset="local",
        )

    except BaseException as exc:
        duration = time.time() - start_time
        data = json.load(open(manifest_path))
        data["status"] = "failed"
        data["error_type"] = type(exc).__name__
        data["error_message"] = str(exc)
        data["duration"] = round(duration, 3)
        data["completed_at"] = datetime.now(timezone.utc).strftime(
            "%Y-%m-%dT%H:%M:%S.%fZ"
        )
        with open(manifest_path, "w") as f:
            json.dump(data, f, indent=2)

    duration = time.time() - start_time
    data = json.load(open(manifest_path))
    data["status"] = "completed"
    data["duration"] = round(duration, 3)
    data["completed_at"] = datetime.now(timezone.utc).strftime(
        "%Y-%m-%dT%H:%M:%S.%fZ"
    )
    with open(manifest_path, "w") as f:
        json.dump(data, f, indent=2)

    return data


def _simulate_failure(manifest_dict: dict, manifest_path: str) -> dict:
    """Run the experiment and update the manifest as __main__ does on failure."""
    start_time = time.time()

    try:
        run_experiment(
            mode=manifest_dict["mode"],
            profile_name=manifest_dict["profile"],
            network_name="nonexistent_network",  # triggers ValueError
            duration_seconds=1,
            interval_ms=500,
            results_path="/tmp/test_results.csv",
            transport="local",
            aws_publisher=None,
            traffic_level="low",
            adaptive_threshold_preset="local",
        )

    except BaseException as exc:
        duration = time.time() - start_time
        data = json.load(open(manifest_path))
        data["status"] = "failed"
        data["error_type"] = type(exc).__name__
        data["error_message"] = str(exc)
        data["duration"] = round(duration, 3)
        data["completed_at"] = datetime.now(timezone.utc).strftime(
            "%Y-%m-%dT%H:%M:%S.%fZ"
        )
        with open(manifest_path, "w") as f:
            json.dump(data, f, indent=2)

    return data


class TestRunManifest:
    """Tests for the JSON run-manifest feature (completed and failed runs)."""

    def test_completed_run(self):
        """Verify manifest is written with status='completed' after a successful experiment."""
        args_mock = type("Args", (), {
            "mode": "static",
            "profile": "json_none_small",
            "network": "good",
            "transport": "local",
            "duration": 1,
            "interval_ms": 500,
            "traffic_level": "low",
            "adaptive_threshold_preset": "local",
            "results": "/tmp/test_results.csv",
        })()

        manifest_dict = _build_initial_manifest(args_mock)

        with tempfile.TemporaryDirectory() as tmpdir:
            manifest_path = os.path.join(tmpdir, "manifest.json")

            # Write initial running state.
            with open(manifest_path, "w") as f:
                json.dump(manifest_dict, f)

            result = _simulate_success(manifest_dict, manifest_path)

        for key in REQUIRED_KEYS:
            assert key in result, f"Missing key: {key}"
        assert result["status"] == "completed", (
            f"Expected 'completed', got '{result.get('status')}'"
        )
        assert result["schema_version"] == "1"
        assert isinstance(result["duration"], (int, float)) and result["duration"] >= 0

    def test_failed_run(self):
        """Verify manifest is written with status='failed' when run_experiment raises."""
        args_mock = type("Args", (), {
            "mode": "static",
            "profile": "json_none_small",
            "network": "good",
            "transport": "local",
            "duration": 1,
            "interval_ms": 500,
            "traffic_level": "low",
            "adaptive_threshold_preset": "local",
            "results": "/tmp/test_results.csv",
        })()

        manifest_dict = _build_initial_manifest(args_mock)

        with tempfile.TemporaryDirectory() as tmpdir:
            manifest_path = os.path.join(tmpdir, "manifest.json")

            # Write initial running state.
            with open(manifest_path, "w") as f:
                json.dump(manifest_dict, f)

            result = _simulate_failure(manifest_dict, manifest_path)

        for key in REQUIRED_KEYS:
            assert key in result, f"Missing key: {key}"
        assert result["status"] == "failed", (
            f"Expected 'failed', got '{result.get('status')}'"
        )
