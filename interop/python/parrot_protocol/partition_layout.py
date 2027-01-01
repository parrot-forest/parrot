"""Versioned partition layout hashing shared with Parrot's Rust node."""

from __future__ import annotations

import hashlib


_PREFIX = b"parrot-partition-v1"
_FNV_PREFIX = b"parrot-partition-fnv1a-split-mix64-v1"
_SEGMENT_CHARS = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_."


def _validate(mode: str, partition_count: int, key_codec: str, key: str,
              hash_algorithm: str) -> None:
    if mode not in {"direct", "partitioned"}:
        raise ValueError("invalid partition layout mode")
    if type(partition_count) is not int or not 1 <= partition_count <= 1_048_576:
        raise ValueError("invalid partition count")
    if mode == "direct" and partition_count != 1:
        raise ValueError("direct layout must have one partition")
    if key_codec not in {"utf8", "length-prefixed"}:
        raise ValueError("invalid partition key codec")
    if hash_algorithm not in {"sha256", "fnv1a-split-mix64", "fnv1a"}:
        raise ValueError("invalid partition hash algorithm")
    if not isinstance(key, str) or not key or key in {".", ".."} or len(key.encode("utf-8")) > 256 \
            or any(ord(char) > 0x7F or char not in _SEGMENT_CHARS
                   for char in key):
        raise ValueError("invalid shard entity key")


def _fnv1a_split_mix64(data: bytes) -> int:
    mask = (1 << 64) - 1
    value = 0xCBF29CE484222325
    for byte in data:
        value = ((value ^ byte) * 0x100000001B3) & mask
    value = (value + 0x9E3779B97F4A7C15) & mask
    value = ((value ^ (value >> 30)) * 0xBF58476D1CE4E5B9) & mask
    value = ((value ^ (value >> 27)) * 0x94D049BB133111EB) & mask
    return (value ^ (value >> 31)) & mask


def partition_for(mode: str, partition_count: int, hash_seed: int, key_codec: str, key: str,
                  hash_algorithm: str = "sha256") -> int:
    """Return the stable logical partition for an admitted key."""
    _validate(mode, partition_count, key_codec, key, hash_algorithm)
    if type(hash_seed) is not int or not 0 <= hash_seed < 1 << 64:
        raise ValueError("invalid hash seed")
    if mode == "direct":
        return 0
    encoded = key.encode("utf-8")
    input_bytes = bytearray(_PREFIX if hash_algorithm == "sha256" else _FNV_PREFIX)
    input_bytes.extend(hash_seed.to_bytes(8, "big"))
    width = 8 if key_codec == "utf8" else 4
    input_bytes.extend(len(encoded).to_bytes(width, "big"))
    input_bytes.extend(encoded)
    if hash_algorithm == "sha256":
        value = int.from_bytes(hashlib.sha256(input_bytes).digest()[:8], "big")
    else:
        value = _fnv1a_split_mix64(input_bytes)
    return value % partition_count


def routing_key(layout_id: str, revision: int, mode: str, partition_count: int,
                hash_seed: int, key_codec: str, key: str,
                hash_algorithm: str = "sha256") -> str:
    """Return the routing key used by the node for a logical entity."""
    if not isinstance(layout_id, str) or not layout_id or "\x00" in layout_id \
            or len(layout_id.encode("utf-8")) > 128:
        raise ValueError("invalid layout id")
    if type(revision) is not int or not 1 <= revision < 1 << 64:
        raise ValueError("invalid layout revision")
    partition = partition_for(mode, partition_count, hash_seed, key_codec, key, hash_algorithm)
    return key if mode == "direct" else f"{layout_id}@{revision}:{partition:08d}"
