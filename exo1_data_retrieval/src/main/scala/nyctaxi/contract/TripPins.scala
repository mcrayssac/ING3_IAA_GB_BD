package nyctaxi.contract

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import scala.jdk.CollectionConverters._
import scala.util.Using

/** What a complete decoding of a Parquet file observes, whatever the time or runtime of the read. */
final case class DecodedShape(parquetSchema: String, sparkSchema: String, rowCount: Long)

/** Size, SHA-256, and decoded shape of one accepted trip file. */
final case class TripPin(bytes: Long, sha256: String, shape: DecodedShape)

/** Pinned identity of the accepted TLC trip files, format version 1 (interface I1, task M2.4).
  * Filenames, source URLs, and object keys stay derived from `StorageLayout`.
  *
  * Input: the bundled `tlc-trip-pins.json`, or other bytes in the same format.
  * Output: the pin of each selected month. The Spark schema is compact JSON, as Spark reports it.
  * Failure: an unsupported format version, a missing or unexpected month, or an invalid field throws
  *   `IllegalArgumentException` on first use. Malformed JSON throws the parser's exception.
  */
object TripPins {
    private val mapper = new ObjectMapper()

    // LIMIT: pins identify the bytes this project already decoded in M2.2, not checksums authenticated by
    // TLC. An upstream republication of a month fails verification instead of replacing the original.
    private lazy val bundled: Map[Month, TripPin] = parse(resource)

    /** The pin of one selected month. */
    def of(month: Month): TripPin =
        bundled.getOrElse(month, throw new IllegalArgumentException(s"No pinned trip file for $month"))

    /** The bundled pin resource, exactly as packaged with the application. */
    def resource: Array[Byte] =
        Using.resource(getClass.getResourceAsStream("/tlc-trip-pins.json")) { stream =>
            require(stream != null, "Missing trip pin resource")
            stream.readAllBytes()
        }

    /** Reads version 1 pins, requiring exactly the selected months and a valid pin for each. */
    def parse(json: Array[Byte]): Map[Month, TripPin] = {
        val root = mapper.readTree(json)
        val version = root.path("formatVersion")
        require(version.isIntegralNumber && version.asLong() == 1L, "Unsupported trip pin format")
        val months = root.path("months")
        val names = months.fieldNames().asScala.toSet
        require(
            months.isObject && names == Month.selected.map(_.value).toSet,
            s"Trip pins must cover exactly ${Month.selected.mkString(", ")}"
        )
        Month.selected.map(month => month -> pin(month, months.path(month.value))).toMap
    }

    /** Validates one month's fields, keeping the Spark schema in the compact form sidecars compare. */
    private def pin(month: Month, node: JsonNode): TripPin = {
        val bytes = node.path("bytes")
        val sha256 = node.path("sha256")
        val rows = node.path("rowCount")
        val parquet = node.path("parquetSchema")
        val spark = node.path("sparkSchema")
        require(
            bytes.isIntegralNumber && bytes.canConvertToLong && bytes.asLong() > 0 &&
                sha256.isTextual && sha256.asText().matches("[0-9a-f]{64}") &&
                rows.isIntegralNumber && rows.canConvertToLong && rows.asLong() >= 0 &&
                parquet.isTextual && parquet.asText().nonEmpty && spark.isObject,
            s"Invalid trip pin for $month"
        )
        val shape = DecodedShape(parquet.asText(), spark.toString, rows.asLong())
        TripPin(bytes.asLong(), sha256.asText(), shape)
    }
}
