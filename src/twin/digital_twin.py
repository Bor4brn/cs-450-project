from __future__ import annotations

import time
from typing import Any, Dict, List, Tuple

class DigitalTwinState:
    def __init__(self):
        self.assets: Dict[str, Dict[str, Any]] = {}

    def update_from_events(self, events: List[Dict[str, Any]]) -> Tuple[int, float, float]:
        receive_time_ms = time.time() * 1000.0
        lags = []

        for event in events:
            asset_id = event["asset_id"]
            lag_ms = receive_time_ms - float(event["sensor_timestamp_ms"])
            lags.append(lag_ms)

            self.assets[asset_id] = {
                "seq": event["seq"],
                "temperature": event["temperature"],
                "vibration": event["vibration"],
                "load": event["load"],
                "rpm": event["rpm"],
                "last_sensor_timestamp_ms": event["sensor_timestamp_ms"],
                "last_receive_time_ms": receive_time_ms,
                "freshness_lag_ms": lag_ms,
            }

        avg_lag = sum(lags) / len(lags) if lags else 0.0
        max_lag = max(lags) if lags else 0.0
        return len(events), avg_lag, max_lag
