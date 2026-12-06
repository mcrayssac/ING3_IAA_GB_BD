package nyctaxi.contract

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import com.fasterxml.jackson.databind.node.ObjectNode
import java.nio.charset.StandardCharsets
import org.scalatest.funsuite.AnyFunSuite

/** Pins are a published contract, so every value is checked against the M2.2 source catalog. */
class TripPinsSpec extends AnyFunSuite {
    private val mapper = new ObjectMapper()
    private val checksums = Map(
        "2026-05" -> "9aa5a1609e2bf07d9051b7d530de05b1019e12a560ecb2c59c137c8b3a8b6750",
        "2026-06" -> "f340c62a18885c56176433c9db28e97d0a8a14e6e49869276ad8afb20ebf088b",
        "2026-07" -> "3260bb629c2f334055f8a566cbb02c15476b15120c45d7ad0aae46fc4bb06612"
    )

    test("the bundled pins match the catalogued bytes, checksums, row counts, and columns") {
        val catalog = Vector(
            ("2026-05", 69699174L, 4090836L, 20),
            ("2026-06", 65465637L, 3837248L, 21),
            ("2026-07", 61685033L, 3530109L, 21)
        )
        for ((month, bytes, rows, columns) <- catalog) {
            val pin = TripPins.of(Month(month))
            assert(pin.bytes == bytes && pin.sha256 == checksums(month) && pin.shape.rowCount == rows)
            assert(pin.shape.parquetSchema.startsWith("message schema {\n  optional int32 VendorID;"))
            // Compact JSON, the form Spark reports and sidecar comparison uses.
            assert(pin.shape.sparkSchema.startsWith(
                """{"type":"struct","fields":[{"name":"VendorID","type":"integer","nullable":true,"""
            ))
            assert(mapper.readTree(pin.shape.sparkSchema).path("fields").size() == columns)
        }
        intercept[IllegalArgumentException](TripPins.of(Month("2026-08")))
    }

    test("unsupported versions, missing or extra months, and invalid fields are rejected") {
        def changed(edit: ObjectNode => Unit): Array[Byte] = {
            val root = mapper.readTree(TripPins.resource).asInstanceOf[ObjectNode]
            edit(root)
            mapper.writeValueAsBytes(root)
        }
        def months(root: ObjectNode): ObjectNode = root.path("months").asInstanceOf[ObjectNode]
        def may(root: ObjectNode): ObjectNode = months(root).path("2026-05").asInstanceOf[ObjectNode]
        assert(TripPins.parse(changed(_ => ())).size == 3)
        val malformed = Vector(
            changed(_.put("formatVersion", 2)),
            changed(_.remove("formatVersion")),
            changed(root => months(root).remove("2026-06")),
            changed(root => months(root).set[JsonNode]("2026-08", may(root).deepCopy())),
            changed(root => may(root).put("bytes", 0)),
            changed(root => may(root).put("sha256", "not-a-checksum")),
            changed(root => may(root).put("rowCount", "many")),
            changed(root => may(root).remove("parquetSchema")),
            changed(root => may(root).put("sparkSchema", "{}"))
        )
        malformed.foreach(bytes => intercept[IllegalArgumentException](TripPins.parse(bytes)))
        intercept[Exception](TripPins.parse("not json".getBytes(StandardCharsets.UTF_8)))
    }
}
