package parrot.protocol.jvm

import com.fasterxml.jackson.databind.JsonNode

import java.nio.charset.StandardCharsets
import scala.jdk.CollectionConverters._

/** Strict consumer for the language-neutral Agent MediaRef authorization record. */
object AgentMedia {
  final case class Authorized(
      tenant: String,
      namespace: String,
      key: String,
      mediaType: String,
      sizeBytes: Long,
      version: String,
      checksumSha256: String,
      expiresAtMs: Long
  )

  private val TopLevel = Set("format", "frozen", "schema_version", "tenant_id", "media_ref", "authorization")
  private val MediaFields = Set("source", "media_type", "size_bytes", "duration_ms", "width", "height", "checksum", "version", "expires_at_ms")
  private val AuthorizationFields = Set("tenant_id", "version", "size_bytes", "checksum_sha256", "expires_at_ms")

  def validate(root: JsonNode, tenant: String, nowMs: Long, maxBytes: Long = 4L * 1024 * 1024): Authorized = {
    exactFields(root, TopLevel, "media authorization")
    require(root.get("format").asText() == "parrot-agent-media-auth-v1" && root.get("frozen").asBoolean(false), "unsupported media authorization format")
    require(root.get("schema_version").asInt(-1) == 1 && tenant.nonEmpty && root.get("tenant_id").asText() == tenant, "tenant or schema mismatch")

    val media = root.get("media_ref")
    exactFields(media, MediaFields, "media_ref")
    val source = media.get("source")
    exactFields(source, Set("Reference"), "media_ref.source")
    val reference = source.get("Reference")
    exactFields(reference, Set("namespace", "key"), "media_ref.source.Reference")
    val namespace = text(reference, "namespace")
    val key = text(reference, "key")
    require(namespace == s"memory:$tenant" && key.nonEmpty, "media reference is outside the tenant namespace")
    val mediaType = text(media, "media_type")
    require(mediaType.trim.nonEmpty, "media type is empty")
    require(media.get("duration_ms").isNull && media.get("width").asInt(-1) == 1 && media.get("height").asInt(-1) == 1, "unsupported media dimensions or duration")

    val size = integral(media, "size_bytes")
    require(size > 0 && size <= maxBytes, "media size is outside the consumer budget")
    val checksum = media.get("checksum")
    require(checksum.isArray && checksum.size() == 32 && checksum.elements().asScala.forall(v => v.isIntegralNumber && v.asInt() >= 0 && v.asInt() <= 255), "invalid media checksum")
    val digestBytes = checksum.elements().asScala.map(_.asInt().toByte).toArray
    val checksumHex = digestBytes.map(b => f"${b & 0xff}%02x").mkString
    val version = text(media, "version")
    require(version.trim.nonEmpty, "media version is missing")
    val expires = integral(media, "expires_at_ms")
    require(expires > nowMs, "media reference is expired")

    val auth = root.get("authorization")
    exactFields(auth, AuthorizationFields, "authorization")
    require(text(auth, "tenant_id") == tenant && text(auth, "version") == version, "authorization identity does not match MediaRef")
    require(text(auth, "size_bytes") == size.toString && text(auth, "expires_at_ms") == expires.toString, "authorization bounds do not match MediaRef")
    require(text(auth, "checksum_sha256") == checksumHex, "authorization checksum does not match MediaRef")
    Authorized(tenant, namespace, key, mediaType, size, version, checksumHex, expires)
  }

  private def exactFields(node: JsonNode, expected: Set[String], name: String): Unit = {
    require(node != null && node.isObject && node.fieldNames().asScala.toSet == expected, s"$name fields do not match the v1 contract")
  }

  private def text(node: JsonNode, key: String): String = {
    val value = node.get(key)
    require(value != null && value.isTextual, s"$key must be text")
    value.asText()
  }

  private def integral(node: JsonNode, key: String): Long = {
    val value = node.get(key)
    require(value != null && value.isIntegralNumber, s"$key must be an integer")
    value.asLong()
  }
}
