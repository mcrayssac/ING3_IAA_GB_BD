package nyctaxi.direct

import com.fasterxml.jackson.databind.ObjectMapper
import java.net.URI
import java.time.Instant
import nyctaxi.contract.{DecodedShape, Month, StorageKey, TripPin}
import nyctaxi.shared.{RuntimeVersions, Verification}
import org.scalatest.funsuite.AnyFunSuite
import scala.jdk.CollectionConverters._

/** The direct receipt is a published format: field names and order must not drift. */
class DirectReceiptCodecSpec extends AnyFunSuite {
    private val mapper = new ObjectMapper()
    private val verification = Verification(
        "message schema {}",
        """{"type":"struct","fields":[]}""",
        10L,
        "2026-12-05T00:00:00Z",
        "21",
        "2.13",
        "4.2.0"
    )
    private val pin = TripPin(3L, "a" * 64, DecodedShape("message schema {}", "{}", 10L))

    private def entry(action: String, transfer: Option[Transfer]): DirectEntry = DirectEntry(
        StorageKey("nyc_raw/a"),
        3L,
        "a" * 64,
        action,
        "2026-12-05T00:00:01Z",
        URI.create("https://example.org/a"),
        transfer,
        pin,
        verification
    )

    test("format version 1 keeps its field names and order, with transfer details only for downloads") {
        val downloaded =
            entry("downloaded", Some(Transfer("https://example.org/final", "2026-12-05T00:00:00Z")))
        val receipt = DirectReceipt(
            "nyc-taxi",
            URI.create("http://localhost:9000"),
            Vector(Month("2026-05"), Month("2026-06")),
            Vector(downloaded, entry("reused", None)),
            "R",
            Instant.parse("2026-12-05T00:00:02Z"),
            RuntimeVersions("21", "2.13", "4.2.0")
        )
        val json = mapper.readTree(DirectReceiptCodec.toJson(receipt))
        assert(json.fieldNames().asScala.toVector == Vector(
            "formatVersion",
            "bucket",
            "endpoint",
            "months",
            "objects",
            "runId",
            "completedAt",
            "versions"
        ))
        val first = json.path("objects").get(0)
        assert(first.fieldNames().asScala.toVector ==
            Vector("key", "bytes", "sha256", "action", "verifiedAt", "source", "pin", "verification"))
        assert(first.path("source").fieldNames().asScala.toVector ==
            Vector("requestedUrl", "finalUrl", "retrievedAt"))
        assert(first.path("pin").fieldNames().asScala.toVector == Vector("bytes", "sha256", "rowCount"))
        assert(first.path("verification").fieldNames().asScala.toVector ==
            Vector("rowCount", "parquetSchema", "verifiedAt", "sparkSchema", "versions"))
        assert(first.path("verification").path("sparkSchema").isObject)
        val second = json.path("objects").get(1)
        assert(second.path("action").asText() == "reused" &&
            second.path("source").fieldNames().asScala.toVector == Vector("requestedUrl"))
        assert(json.path("formatVersion").asInt() == 1 && json.path("months").get(1).asText() == "2026-06")
    }
}
