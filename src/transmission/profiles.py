from __future__ import annotations

from dataclasses import dataclass
from typing import Optional, Dict

@dataclass(frozen=True)
class TransmissionProfile:
    name: str
    encoding: str
    compression: str
    zstd_level: Optional[int]
    batch_size: int

PROFILES: Dict[str, TransmissionProfile] = {
    "json_none_small": TransmissionProfile("json_none_small", "json", "none", None, 5),
    "json_zstd_small": TransmissionProfile("json_zstd_small", "json", "zstd", 1, 5),
    "avro_zstd_medium": TransmissionProfile("avro_zstd_medium", "avro", "zstd", 3, 20),
    "avro_zstd_large": TransmissionProfile("avro_zstd_large", "avro", "zstd", 7, 50),

    "P0_GOOD": TransmissionProfile("P0_GOOD", "json", "zstd", 1, 5),
    "P1_MEDIUM": TransmissionProfile("P1_MEDIUM", "avro", "zstd", 3, 10),
    "P2_POOR": TransmissionProfile("P2_POOR", "avro", "zstd", 7, 20),
}
