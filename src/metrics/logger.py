from __future__ import annotations

import csv
import os
from dataclasses import dataclass, asdict
from typing import Optional

@dataclass
class BatchMetric:
    run_id: str
    mode: str
    network: str
    traffic_level: str
    profile: str
    batch_id: int
    batch_size: int
    delivered: bool
    encoding: str
    compression: str
    zstd_level: Optional[int]
    raw_json_size_bytes: int
    encoded_size_bytes: int
    compressed_size_bytes: int
    encode_time_ms: float
    compress_time_ms: float
    simulated_network_latency_ms: float
    publish_status: str
    publish_latency_ms: float
    publish_attempt_count: int
    effective_publish_throughput_bytes_per_second: float
    ack_status: str
    cloud_ack_latency_ms: float
    lambda_ack_send_time_ms: float
    edge_cpu_load_percent: float
    decode_time_ms: float
    avg_freshness_lag_ms: float
    max_freshness_lag_ms: float
    compression_ratio_vs_json: float

class CsvMetricLogger:
    def __init__(self, path: str):
        self.path = path
        os.makedirs(os.path.dirname(path), exist_ok=True)
        self.fieldnames = list(BatchMetric.__dataclass_fields__.keys())

        if not os.path.exists(path):
            with open(path, "w", newline="", encoding="utf-8") as file:
                writer = csv.DictWriter(file, fieldnames=self.fieldnames)
                writer.writeheader()

    def write(self, metric: BatchMetric) -> None:
        with open(self.path, "a", newline="", encoding="utf-8") as file:
            writer = csv.DictWriter(file, fieldnames=self.fieldnames)
            writer.writerow(asdict(metric))
