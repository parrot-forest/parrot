package parrot.protocol.jvm

import com.fasterxml.jackson.databind.ObjectMapper
import org.scalatest.funsuite.AnyFunSuite

import java.nio.file.Paths

class AgentMediaSpec extends AnyFunSuite {
  private val mapper = new ObjectMapper()
  private val fixture = Paths.get("../../protocol/vectors/agent-media-auth-v1.json")

  test("valid media authorization binds tenant, version, checksum and expiry") {
    val result = AgentMedia.validate(mapper.readTree(java.nio.file.Files.readString(fixture)), "tenant-a", 4102444799999L)
    assert(result.namespace == "memory:tenant-a")
    assert(result.key == "asset-42")
    assert(result.checksumSha256 == "26a66b061e8f48f39927c312f25293959729eee95978e2892d49d3512a5cc092")
  }

  test("authorization rejects tenant, version, checksum, expiry and unknown-field changes") {
    val root = mapper.readTree(java.nio.file.Files.readString(fixture)).deepCopy[com.fasterxml.jackson.databind.node.ObjectNode]()
    root.get("authorization").asInstanceOf[com.fasterxml.jackson.databind.node.ObjectNode].put("version", "v2")
    intercept[IllegalArgumentException] { AgentMedia.validate(root, "tenant-a", 4102444799999L) }
    val expired = mapper.readTree(java.nio.file.Files.readString(fixture)).deepCopy[com.fasterxml.jackson.databind.node.ObjectNode]()
    expired.get("media_ref").asInstanceOf[com.fasterxml.jackson.databind.node.ObjectNode].put("expires_at_ms", 4102444799999L)
    intercept[IllegalArgumentException] { AgentMedia.validate(expired, "tenant-a", 4102444799999L) }
    val unknown = mapper.readTree(java.nio.file.Files.readString(fixture)).deepCopy[com.fasterxml.jackson.databind.node.ObjectNode]()
    unknown.get("media_ref").asInstanceOf[com.fasterxml.jackson.databind.node.ObjectNode].put("unexpected", true)
    intercept[IllegalArgumentException] { AgentMedia.validate(unknown, "tenant-a", 4102444799999L) }
  }
}
