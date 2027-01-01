package parrot.protocol.jvm

import org.scalatest.funsuite.AnyFunSuite
import scala.io.Source
import scala.util.Using

class PartitionLayoutSpec extends AnyFunSuite {
  private val vectors = Using.resource(Source.fromFile("../../protocol/vectors/partition-layout-v1.tsv"))(_.getLines()
    .filterNot(line => line.isEmpty || line.startsWith("#"))
    .map(_.split("\t", -1).toVector)
    .toVector)
  private val algorithmVectors = Using.resource(Source.fromFile("../../protocol/vectors/partition-layout-algorithms-v1.tsv"))(_.getLines()
    .filterNot(line => line.isEmpty || line.startsWith("#"))
    .map(_.split("\t", -1).toVector)
    .toVector)

  vectors.foreach { row =>
    test(s"partition vector ${row.head}") {
      assert(row.size == 10)
      val Array(_, mode, layout, revision, count, seed, codec, key, expected, route) = row.toArray
      assert(PartitionLayout.partitionFor(mode, count.toInt, seed.toLong, codec, key) == expected.toInt)
      assert(PartitionLayout.routingKey(layout, revision.toLong, mode, count.toInt, seed.toLong, codec, key) == route)
    }
  }

  algorithmVectors.foreach { row =>
    test(s"partition algorithm vector ${row.head}") {
      assert(row.size == 11)
      val Array(_, algorithm, mode, layout, revision, count, seed, codec, key, expected, route) = row.toArray
      assert(PartitionLayout.partitionFor(mode, count.toInt, seed.toLong, codec, key, algorithm) == expected.toInt)
      assert(PartitionLayout.routingKey(layout, revision.toLong, mode, count.toInt, seed.toLong, codec, key, algorithm) == route)
    }
  }

  test("rejects invalid direct and empty keys") {
    intercept[IllegalArgumentException] { PartitionLayout.partitionFor("direct", 2, 1, "utf8", "key") }
    intercept[IllegalArgumentException] { PartitionLayout.partitionFor("partitioned", 4, 1, "utf8", "") }
  }

  test("supports configured FNV partition hashing") {
    assert(PartitionLayout.partitionFor("partitioned", 32, 42, "utf8", "customer-1", "fnv1a-split-mix64") == 27)
    assert(PartitionLayout.partitionFor("partitioned", 32, 42, "utf8", "sensor-42", "fnv1a-split-mix64") == 4)
    assert(PartitionLayout.partitionFor("partitioned", 32, 42, "length-prefixed", "customer-1", "fnv1a-split-mix64") == 16)
    assert(PartitionLayout.routingKey("orders", 7, "partitioned", 32, 42, "utf8", "customer-1", "fnv1a-split-mix64") == "orders@7:00000027")
    intercept[IllegalArgumentException] {
      PartitionLayout.partitionFor("partitioned", 4, 1, "utf8", "key", "unknown")
    }
  }
}
