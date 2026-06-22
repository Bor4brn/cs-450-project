# CS 450 — Adaptive Digital Twin Experiment Runner

Simulates sensor data from a motor digital twin, applies transmission
profiles (encoding + compression), and measures delivery performance
across varying network conditions.

## Quick Start

```bash
python3 -m src.main --mode static --profile json_none_small --network good --duration 5 --results results/metrics.csv
```

## CLI Arguments

| Argument | Choices | Default | Description |
|---|---|---|---|
| `--mode` | `static`, `adaptive` | `static` | Profile selection strategy |
| `--profile` | see `src/transmission/profiles.py` | `json_none_small` | Transmission profile |
| `--network` | `good`, `medium`, `poor`, `changing` | `good` | Network condition |
| `--transport` | `local`, `aws-iot` | `local` | Delivery transport |
| `--duration` | int | `30` | Run duration in seconds |
| `--interval-ms` | int | `50` | Sensor sampling interval |
| `--traffic-level` | `custom`, `low`, `medium`, `high` | `custom` | Traffic level preset |
| `--adaptive-threshold-preset` | see `src/policy/adaptive_policy.py` | `local` | Adaptive policy thresholds |
| `--results` | path | `results/metrics.csv` | Output CSV path |

### AWS IoT transport

When `--transport aws-iot` is used, the following arguments configure the
publisher:

| Argument | Default | Description |
|---|---|---|
| `--aws-iot-endpoint` | env `AWS_IOT_ENDPOINT` | IoT core endpoint |
| `--aws-iot-cert` | env `AWS_IOT_CERT` | Client certificate path |
| `--aws-iot-key` | env `AWS_IOT_KEY` | Private key path |
| `--aws-iot-root-ca` | env `AWS_IOT_ROOT_CA` | Root CA path |
| `--aws-iot-client-id` | auto-generated | MQTT client ID |
| `--aws-iot-topic-prefix` | `cs450/adaptive-twin` | Topic prefix |
| `--aws-region` | `us-east-1` | AWS region |
| `--publish-timeout-seconds` | `5.0` | Publish timeout |
| `--ack-timeout-seconds` | `5.0` | Acknowledgement timeout |

## Run Manifest

Pass `--run-manifest PATH` to write an atomic JSON metadata file that
tracks the lifecycle of a single experiment run.

### Example

```bash
python3 -m src.main \
  --mode static \
  --profile json_none_small \
  --network good \
  --duration 5 \
  --results results/metrics.csv \
  --run-manifest run.json
```

### Manifest fields

| Field | Type | Description |
|---|---|---|
| `schema_version` | string | Always `"1"` |
| `run_id` | string | Unique UUID hex |
| `status` | string | `running` → `completed` or `failed` |
| `started_at` | string | ISO-8601 UTC timestamp |
| `completed_at` | string | ISO-8601 UTC timestamp (set on finish) |
| `mode` | string | `static` or `adaptive` |
| `profile` | string | Transmission profile name |
| `network` | string | Network scenario |
| `transport` | string | `local` or `aws-iot` |
| `duration` | float | Run duration in seconds |
| `interval_ms` | int | Sensor sampling interval |
| `traffic_level` | string | Traffic level preset |
| `adaptive_threshold_preset` | string | Adaptive threshold preset |
| `results_path` | string | CSV output path |
| `error_type` | string | Exception class name (only on `failed`) |
| `error_message` | string | Exception message (only on `failed`) |

### Status values

- **`running`** — written at startup.
- **`completed`** — written after `run_experiment()` returns successfully.
- **`failed`** — written when `run_experiment()` raises; includes
  `error_type` and `error_message`.

The manifest is written atomically (temp file + `os.replace`) so partial
writes cannot corrupt the file.

## Results

The default output is `results/metrics.csv`. Each row is a batch with
columns such as:

- `batch_id`, `delivered`, `profile`, `encoding`, `compression`
- `encode_time_ms`, `compress_time_ms`, `simulated_network_latency_ms`
- `compression_ratio_vs_json`
- `publish_status`, `publish_latency_ms`, `ack_status` (when `--transport aws-iot`)
- `edge_cpu_load_percent`, `avg_freshness_lag_ms`, `max_freshness_lag_ms`

### Building tables and graphs

```python
import pandas as pd

df = pd.read_csv("results/metrics.csv")

# Average delivery rate by profile
print(df.groupby("profile")["delivered"].mean())

# Latency distribution
df["simulated_network_latency_ms"].hist(bins=50)
```

## Build

```bash
python3 -m compileall -q src tests
```

## Tests

```bash
python3 -m pytest tests/ -q
```
