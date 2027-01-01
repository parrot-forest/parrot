import pathlib

import pytest

from parrot_protocol.partition_layout import partition_for, routing_key


VECTORS = pathlib.Path(__file__).resolve().parents[3] / "protocol" / "vectors" / "partition-layout-v1.tsv"


def rows():
    for line in VECTORS.read_text(encoding="utf-8").splitlines():
        if not line or line.startswith("#"):
            continue
        fields = line.split("\t")
        assert len(fields) == 10
        name, mode, layout_id, revision, count, seed, codec, key, part, route = fields
        yield name, mode, layout_id, int(revision), int(count), int(seed), codec, key, int(part), route


@pytest.mark.parametrize("name,mode,layout_id,revision,count,seed,codec,key,expected,route", rows())
def test_partition_vectors(name, mode, layout_id, revision, count, seed, codec, key, expected, route):
    assert partition_for(mode, count, seed, codec, key) == expected, name
    assert routing_key(layout_id, revision, mode, count, seed, codec, key) == route, name


def test_partition_rejects_ambiguous_or_oversized_inputs():
    with pytest.raises(ValueError):
        partition_for("partitioned", 0, 1, "utf8", "key")
    with pytest.raises(ValueError):
        partition_for("direct", 2, 1, "utf8", "key")
    with pytest.raises(ValueError):
        partition_for("partitioned", 4, 1, "utf8", "")
    with pytest.raises(ValueError):
        partition_for("partitioned", 4, 1, "utf8", "\x00key")
    with pytest.raises(ValueError):
        partition_for("partitioned", 4, 1, "utf8", "设备-42")
    with pytest.raises(ValueError):
        partition_for("partitioned", 4, 1, "utf8", "x" * 257)


@pytest.mark.parametrize("codec, key, expected", [
    ("utf8", "customer-1", 27),
    ("utf8", "sensor-42", 4),
    ("length-prefixed", "customer-1", 16),
    ("length-prefixed", "sensor-42", 1),
])
def test_partition_supports_configured_fnv_algorithm(codec, key, expected):
    assert partition_for("partitioned", 32, 42, codec, key, "fnv1a-split-mix64") == expected
    assert routing_key("orders", 7, "partitioned", 32, 42, codec, key,
                       "fnv1a-split-mix64").endswith(f":{expected:08d}")
