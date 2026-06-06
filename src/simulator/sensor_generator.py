from __future__ import annotations

import math
import random
import time
from dataclasses import dataclass, asdict
from typing import Iterator, Dict, Any

@dataclass
class MotorSensorEvent:
    asset_id: str
    seq: int
    sensor_timestamp_ms: float
    temperature: float
    vibration: float
    load: float
    rpm: float

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)

class MotorSensorGenerator:
    def __init__(self, asset_id: str = "motor_001", seed: int = 42):
        self.asset_id = asset_id
        self.seq = 0
        self.rng = random.Random(seed)
        self.start_time = time.time()

    def next_event(self) -> MotorSensorEvent:
        now = time.time()
        t = now - self.start_time

        base_load = 0.65 + 0.18 * math.sin(t / 8.0)
        load = min(0.98, max(0.25, base_load + self.rng.uniform(-0.03, 0.03)))

        rpm = 1450 + 170 * load + self.rng.uniform(-25, 25)
        temperature = 62 + 18 * load + 2.5 * math.sin(t / 15.0) + self.rng.uniform(-0.4, 0.4)
        vibration = 0.22 + 0.18 * load + self.rng.uniform(-0.025, 0.025)

        if self.rng.random() < 0.025:
            vibration += self.rng.uniform(0.25, 0.55)
            temperature += self.rng.uniform(1.5, 4.0)

        event = MotorSensorEvent(
            asset_id=self.asset_id,
            seq=self.seq,
            sensor_timestamp_ms=now * 1000.0,
            temperature=round(temperature, 3),
            vibration=round(vibration, 4),
            load=round(load, 4),
            rpm=round(rpm, 2),
        )
        self.seq += 1
        return event

    def stream(self, interval_ms: int = 50) -> Iterator[Dict[str, Any]]:
        while True:
            yield self.next_event().to_dict()
            time.sleep(interval_ms / 1000.0)
