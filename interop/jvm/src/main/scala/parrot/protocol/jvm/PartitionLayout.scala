package parrot.protocol.jvm

import java.nio.charset.StandardCharsets
import java.security.MessageDigest

/** Wire-independent partition hashing shared with the Rust node. */
object PartitionLayout {
  private val Prefix = "parrot-partition-v1".getBytes(StandardCharsets.US_ASCII)

  def partitionFor(mode: String, partitionCount: Int, hashSeed: Long, keyCodec: String, key: String): Int = {
    require(mode == "direct" || mode == "partitioned", "invalid partition layout mode")
    require(partitionCount >= 1 && partitionCount <= 1048576, "invalid partition count")
    require(mode != "direct" || partitionCount == 1, "direct layout must have one partition")
    require(keyCodec == "utf8" || keyCodec == "length-prefixed", "invalid partition key codec")
    require(validSegment(key), "invalid shard entity key")
    val bytes = key.getBytes(StandardCharsets.UTF_8)
    require(bytes.length <= 256, "invalid shard entity key")
    if (mode == "direct") 0
    else {
      val digest = MessageDigest.getInstance("SHA-256")
      digest.update(Prefix)
      digest.update(longBytes(hashSeed))
      if (keyCodec == "utf8") digest.update(longBytes(bytes.length.toLong))
      else digest.update(intBytes(bytes.length))
      digest.update(bytes)
      val first = digest.digest().take(8).foldLeft(BigInt(0))((acc, b) => (acc << 8) | BigInt(b & 0xff))
      (first % partitionCount).toInt
    }
  }

  def routingKey(layoutId: String, revision: Long, mode: String, partitionCount: Int,
                 hashSeed: Long, keyCodec: String, key: String): String = {
    require(layoutId != null && layoutId.nonEmpty && !layoutId.contains('\u0000'), "invalid layout id")
    require(layoutId.getBytes(StandardCharsets.UTF_8).length <= 128, "invalid layout id")
    require(revision > 0, "invalid layout revision")
    val partition = partitionFor(mode, partitionCount, hashSeed, keyCodec, key)
    if (mode == "direct") key else f"$layoutId@$revision:$partition%08d"
  }

  private def longBytes(value: Long): Array[Byte] = Array.tabulate(8)(i => (value >>> (56 - i * 8)).toByte)
  private def intBytes(value: Int): Array[Byte] = Array.tabulate(4)(i => (value >>> (24 - i * 8)).toByte)
  private def validSegment(value: String): Boolean =
    value != null && value.nonEmpty && value != "." && value != ".." &&
      value.getBytes(StandardCharsets.UTF_8).length <= 256 &&
      value.forall(ch => ch <= 0x7f && (ch.isLetterOrDigit || ch == '-' || ch == '_' || ch == '.'))
}
