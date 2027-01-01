import pathlib

import pytest

from parrot_protocol.partition_layout import partition_for, routing_key


VECTORS = pathlib.Path(__file__).resolve().parents[3] / "protocol" / "vectors" / "partition-layout-v1.tsv"
ALGORITHM_VECTORS = pathlib.Path(__file__).resolve().parents[3] / "protocol" / "vectors" / "partition-layout-algorithms-v1.tsv"


def rows():
    for line in VECTORS.read_text(encoding="utf-8").splitlines():
        if not line or line.startswith("#"):
            continue
        fields = line.split("\t")
        assert len(fields) == 10
        name, mode, layout_id, revision, count, seed, codec, key, part, route = fields
        yield name, mode, layout_id, int(revision), int(count), int(seed), codec, key, int(part), route


def algorithm_rows():
    for line in ALGORITHM_VECTORS.read_text(encoding="utf-8").splitlines():
        if not line or line.startswith("#"):
            continue
        fields = line.split("\t")
        assert len(fields) == 11
        name, algorithm, mode, layout_id, revision, count, seed, codec, key, part, route = fields
        yield name, algorithm, mode, layout_id, int(revision), int(count), int(seed), codec, key, int(part), route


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


@pytest.mark.parametrize("name,algorithm,mode,layout_id,revision,count,seed,codec,key,expected,route", algorithm_rows())
def test_partition_algorithm_vectors(name, algorithm, mode, layout_id, revision, count, seed,
                                     codec, key, expected, route):
    assert partition_for(mode, count, seed, codec, key, algorithm) == expected, name
    assert routing_key(layout_id, revision, mode, count, seed, codec, key, algorithm) == route
