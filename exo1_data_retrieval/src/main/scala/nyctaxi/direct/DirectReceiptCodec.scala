package nyctaxi.direct

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import com.fasterxml.jackson.databind.node.ObjectNode
import java.net.URI
import java.time.Instant
import nyctaxi.contract.{Month, StorageKey, TripPin}
import nyctaxi.shared.{RuntimeVersions, Verification}

/** One accepted trip object: how it was obtained, the pin it matched, and its remote decoding.
  * `transfer` is present only when this run downloaded the object.
  */
final case class DirectEntry(
    key: StorageKey,
    bytes: Long,
    sha256: String,
    action: String,
    verifiedAt: String,
    requestedUrl: URI,
    transfer: Option[Transfer],
    pin: TripPin,
    verification: Verification
)

/** Everything recorded about one fully verified direct retrieval run. */
final case class DirectReceipt(
    bucket: String,
    endpoint: URI,
    months: Vector[Month],
    objects: Vector[DirectEntry],
    runId: String,
    completedAt: Instant,
    versions: RuntimeVersions
)

/** Direct retrieval receipt of a fully verified run, format version 1 (interface I3, task M2.4).
  *
  * Input: a `DirectReceipt` built by `DirectRunner` from accepted months.
  * Output: pretty-printed JSON. Field names and their order are part of the published format.
  *   It never contains credentials.
  * Failure: none beyond Jackson errors on malformed Spark schema JSON.
  */
object DirectReceiptCodec {
    private val mapper = new ObjectMapper()

    /** Serializes a receipt with the fields and order of format version 1. */
    def toJson(receipt: DirectReceipt): Array[Byte] = {
        val root = mapper.createObjectNode().put("formatVersion", 1).put("bucket", receipt.bucket)
            .put("endpoint", receipt.endpoint.toString)
        val months = root.putArray("months")
        receipt.months.foreach(month => months.add(month.value))
        val objects = root.putArray("objects")
        receipt.objects.foreach(entry => writeEntry(objects.addObject(), entry))
        root.put("runId", receipt.runId).put("completedAt", receipt.completedAt.toString)
        root.putObject("versions").put("java", receipt.versions.java).put("scala", receipt.versions.scala)
            .put("spark", receipt.versions.spark)
        mapper.writerWithDefaultPrettyPrinter().writeValueAsBytes(root)
    }

    /** One accepted object, its source, its pin, and its remote decoding. */
    private def writeEntry(node: ObjectNode, entry: DirectEntry): Unit = {
        node.put("key", entry.key.value).put("bytes", entry.bytes).put("sha256", entry.sha256)
            .put("action", entry.action).put("verifiedAt", entry.verifiedAt)
        val source = node.putObject("source").put("requestedUrl", entry.requestedUrl.toString)
        entry.transfer.foreach(seen =>
            source.put("finalUrl", seen.finalUrl).put("retrievedAt", seen.retrievedAt)
        )
        node.putObject("pin")
            .put("bytes", entry.pin.bytes)
            .put("sha256", entry.pin.sha256)
            .put("rowCount", entry.pin.shape.rowCount)
        val checked = entry.verification
        val verification = node.putObject("verification").put("rowCount", checked.rowCount)
            .put("parquetSchema", checked.parquetSchema).put("verifiedAt", checked.verifiedAt)
        verification.set[JsonNode]("sparkSchema", mapper.readTree(checked.sparkSchema))
        verification.putObject("versions")
            .put("java", checked.javaVersion)
            .put("scala", checked.scalaVersion)
            .put("spark", checked.sparkVersion)
    }
}
