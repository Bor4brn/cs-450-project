from __future__ import annotations

from typing import Optional
import zstandard as zstd

def compress(payload: bytes, compression: str, level: Optional[int]) -> bytes:
    if compression == "none":
        return payload
    if compression == "zstd":
        compressor = zstd.ZstdCompressor(level=level or 3)
        return compressor.compress(payload)
    raise ValueError(f"Unsupported compression: {compression}")

def decompress(payload: bytes, compression: str) -> bytes:
    if compression == "none":
        return payload
    if compression == "zstd":
        decompressor = zstd.ZstdDecompressor()
        return decompressor.decompress(payload)
    raise ValueError(f"Unsupported compression: {compression}")
