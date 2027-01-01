package parrot.protocol.jvm

import java.nio.charset.StandardCharsets
import java.security.MessageDigest

/** Wire-independent partition hashing shared with the Rust node. */
object PartitionLayout {
  private val Prefix = "parrot-partition-v1".getBytes(StandardCharsets.US_ASCII)
  private val FnvPrefix = "parrot-partition-fnv1a-split-mix64-v1".getBytes(StandardCharsets.US_ASCII)

  def partitionFor(mode: String, partitionCount: Int, hashSeed: Long, keyCodec: String, key: String): Int = {
    partitionFor(mode, partitionCount, hashSeed, keyCodec, key, "sha256")
  }

  def partitionFor(mode: String, partitionCount: Int, hashSeed: Long, keyCodec: String,
                   key: String, hashAlgorithm: String): Int = {
    require(mode == "direct" || mode == "partitioned", "invalid partition layout mode")
    require(partitionCount >= 1 && partitionCount <= 1048576, "invalid partition count")
    require(mode != "direct" || partitionCount == 1, "direct layout must have one partition")
    require(keyCodec == "utf8" || keyCodec == "length-prefixed", "invalid partition key codec")
    require(hashAlgorithm == "sha256" || hashAlgorithm == "fnv1a-split-mix64" || hashAlgorithm == "fnv1a",
      "invalid partition hash algorithm")
    require(validSegment(key), "invalid shard entity key")
    val bytes = key.getBytes(StandardCharsets.UTF_8)
    require(bytes.length <= 256, "invalid shard entity key")
    if (mode == "direct") 0
    else {
      val input = new java.io.ByteArrayOutputStream()
      input.write(if (hashAlgorithm == "sha256") Prefix else FnvPrefix)
      input.write(longBytes(hashSeed))
      if (keyCodec == "utf8") input.write(longBytes(bytes.length.toLong))
      else input.write(intBytes(bytes.length))
      input.write(bytes)
      val value = if (hashAlgorithm == "sha256") {
        val digest = MessageDigest.getInstance("SHA-256").digest(input.toByteArray)
        digest.take(8).foldLeft(BigInt(0))((acc, b) => (acc << 8) | BigInt(b & 0xff)).longValue
      } else fnv1aSplitMix64(input.toByteArray)
      java.lang.Long.remainderUnsigned(value, partitionCount.toLong).toInt
    }
  }

  def routingKey(layoutId: String, revision: Long, mode: String, partitionCount: Int,
                 hashSeed: Long, keyCodec: String, key: String): String = {
    routingKey(layoutId, revision, mode, partitionCount, hashSeed, keyCodec, key, "sha256")
  }

  def routingKey(layoutId: String, revision: Long, mode: String, partitionCount: Int,
                 hashSeed: Long, keyCodec: String, key: String, hashAlgorithm: String): String = {
    require(layoutId != null && layoutId.nonEmpty && !layoutId.contains('\u0000'), "invalid layout id")
    require(layoutId.getBytes(StandardCharsets.UTF_8).length <= 128, "invalid layout id")
    require(revision > 0, "invalid layout revision")
    val partition = partitionFor(mode, partitionCount, hashSeed, keyCodec, key, hashAlgorithm)
    if (mode == "direct") key else f"$layoutId@$revision:$partition%08d"
  }

  private def longBytes(value: Long): Array[Byte] = Array.tabulate(8)(i => (value >>> (56 - i * 8)).toByte)
  private def intBytes(value: Int): Array[Byte] = Array.tabulate(4)(i => (value >>> (24 - i * 8)).toByte)
  private def fnv1aSplitMix64(data: Array[Byte]): Long = {
    var hash = -3750763034362895579L
    data.foreach { byte =>
      hash = (hash ^ (byte & 0xffL)) * 1099511628211L
    }
    var value = hash + -7046029254386353131L
    value = (value ^ (value >>> 30)) * -4658895280553007687L
    value = (value ^ (value >>> 27)) * -7723592293110705685L
    value ^ (value >>> 31)
  }
  private def validSegment(value: String): Boolean =
    value != null && value.nonEmpty && value != "." && value != ".." &&
      value.getBytes(StandardCharsets.UTF_8).length <= 256 &&
      value.forall(ch => ch <= 0x7f && (ch.isLetterOrDigit || ch == '-' || ch == '_' || ch == '.'))
}
