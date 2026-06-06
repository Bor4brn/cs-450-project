from __future__ import annotations

import time
from collections import deque
from dataclasses import dataclass
from typing import Deque

from src.transmission.profiles import PROFILES, TransmissionProfile

POOR_LATENCY_MS = 350.0
MEDIUM_LATENCY_MS = 90.0
POOR_LOSS_RATE = 0.05
MEDIUM_LOSS_RATE = 0.01
POOR_THROUGHPUT_BPS = 1_500.0
MEDIUM_THROUGHPUT_BPS = 3_500.0
SEVERE_CPU_LOAD_PERCENT = 90.0
HIGH_CPU_LOAD_PERCENT = 75.0

@dataclass(frozen=True)
class AdaptiveThresholds:
    medium_latency_ms: float
    poor_latency_ms: float

LOCAL_SIMULATION_THRESHOLDS = AdaptiveThresholds(
    medium_latency_ms=MEDIUM_LATENCY_MS,
    poor_latency_ms=POOR_LATENCY_MS,
)
AWS_ACK_THRESHOLDS = AdaptiveThresholds(
    medium_latency_ms=350.0,
    poor_latency_ms=1200.0,
)
THRESHOLD_PRESETS = {
    "local": LOCAL_SIMULATION_THRESHOLDS,
    "aws-ack": AWS_ACK_THRESHOLDS,
}

def threshold_preset(name: str) -> AdaptiveThresholds:
    try:
        return THRESHOLD_PRESETS[name]
    except KeyError as exc:
        raise ValueError(f"Unsupported adaptive threshold preset: {name}") from exc

class AdaptivePolicy:
    def __init__(
        self,
        cooldown_seconds: float = 5.0,
        thresholds: AdaptiveThresholds = LOCAL_SIMULATION_THRESHOLDS,
    ):
        self.current_profile_name = "P0_GOOD"
        self.last_switch_time = 0.0
        self.cooldown_seconds = cooldown_seconds
        self.thresholds = thresholds
        self.recent_latency_ms: Deque[float] = deque(maxlen=8)
        self.recent_delivery: Deque[bool] = deque(maxlen=8)
        self.recent_throughput_bps: Deque[float] = deque(maxlen=8)
        self.recent_cpu_load_percent: Deque[float] = deque(maxlen=8)
        self.stable_good_count = 0

    def observe(
        self,
        latency_ms: float,
        delivered: bool,
        throughput_bps: float | None = None,
        cpu_load_percent: float | None = None,
    ) -> None:
        self.recent_latency_ms.append(latency_ms)
        self.recent_delivery.append(delivered)
        if throughput_bps is not None and throughput_bps > 0:
            self.recent_throughput_bps.append(throughput_bps)
        if cpu_load_percent is not None and cpu_load_percent >= 0:
            self.recent_cpu_load_percent.append(cpu_load_percent)

    def choose_profile(self) -> TransmissionProfile:
        if not self.recent_latency_ms:
            return PROFILES[self.current_profile_name]

        now = time.time()
        if now - self.last_switch_time < self.cooldown_seconds:
            return PROFILES[self.current_profile_name]

        avg_latency = sum(self.recent_latency_ms) / len(self.recent_latency_ms)
        loss_rate = 1.0 - (sum(1 for delivered in self.recent_delivery if delivered) / len(self.recent_delivery))
        avg_throughput = _average(self.recent_throughput_bps)
        avg_cpu_load = _average(self.recent_cpu_load_percent)

        desired = self.current_profile_name

        poor_network = (
            avg_latency > self.thresholds.poor_latency_ms
            or loss_rate > POOR_LOSS_RATE
            or (avg_throughput is not None and avg_throughput < POOR_THROUGHPUT_BPS)
        )
        medium_network = (
            avg_latency > self.thresholds.medium_latency_ms
            or loss_rate > MEDIUM_LOSS_RATE
            or (avg_throughput is not None and avg_throughput < MEDIUM_THROUGHPUT_BPS)
        )

        if poor_network:
            desired = "P2_POOR"
            self.stable_good_count = 0
        elif medium_network:
            desired = "P1_MEDIUM"
            self.stable_good_count = 0
        else:
            self.stable_good_count += 1
            if self.stable_good_count >= 2:
                desired = "P0_GOOD"

        if avg_cpu_load is not None:
            if avg_cpu_load >= SEVERE_CPU_LOAD_PERCENT:
                desired = "P1_MEDIUM" if poor_network else "P0_GOOD"
                self.stable_good_count = 0
            elif avg_cpu_load >= HIGH_CPU_LOAD_PERCENT and desired == "P2_POOR":
                desired = "P1_MEDIUM"
                self.stable_good_count = 0

        if desired != self.current_profile_name:
            self.current_profile_name = desired
            self.last_switch_time = now

        return PROFILES[self.current_profile_name]

def _average(values: Deque[float]) -> float | None:
    if not values:
        return None
    return sum(values) / len(values)
