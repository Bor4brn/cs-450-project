from __future__ import annotations

import random
import time
from dataclasses import dataclass
from typing import Dict, Tuple

@dataclass(frozen=True)
class NetworkCondition:
    name: str
    min_latency_ms: int
    max_latency_ms: int
    packet_loss_probability: float
    bandwidth_kbps: float
    size_loss_per_kb: float

NETWORKS: Dict[str, NetworkCondition] = {
    "good": NetworkCondition(
        name="good",
        min_latency_ms=20,
        max_latency_ms=50,
        packet_loss_probability=0.0,
        bandwidth_kbps=5000,
        size_loss_per_kb=0.0,
    ),

    "medium": NetworkCondition(
        name="medium",
        min_latency_ms=100,
        max_latency_ms=250,
        packet_loss_probability=0.01,
        bandwidth_kbps=512,
        size_loss_per_kb=0.005,
    ),

    "poor": NetworkCondition(
        name="poor",
        min_latency_ms=400,
        max_latency_ms=800,
        packet_loss_probability=0.04,
        bandwidth_kbps=64,
        size_loss_per_kb=0.02,
    ),
}

def condition_for_changing_scenario(elapsed_seconds: float) -> NetworkCondition:
    phase = int(elapsed_seconds // 22)
    if phase == 0:
        return NETWORKS["good"]
    if phase == 1:
        return NETWORKS["medium"]
    if phase == 2:
        return NETWORKS["poor"]
    return NETWORKS["good"]

def transmit(payload: bytes, condition: NetworkCondition, rng: random.Random) -> Tuple[bool, float]:
    base_latency_ms = rng.uniform(condition.min_latency_ms, condition.max_latency_ms)

    payload_bits = len(payload) * 8
    bandwidth_bits_per_second = condition.bandwidth_kbps * 1000
    transmission_time_ms = (payload_bits / bandwidth_bits_per_second) * 1000

    jitter_ms = rng.uniform(0, transmission_time_ms * 0.15) if transmission_time_ms > 0 else 0

    latency_ms = base_latency_ms + transmission_time_ms + jitter_ms

    payload_kb = len(payload) / 1024
    loss_probability = min(
        0.95,
        condition.packet_loss_probability + payload_kb * condition.size_loss_per_kb
    )

    time.sleep(latency_ms / 1000.0)
    delivered = rng.random() >= loss_probability

    return delivered, latency_ms
