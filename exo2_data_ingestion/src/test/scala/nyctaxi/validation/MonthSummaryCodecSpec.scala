package nyctaxi.validation

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import java.nio.charset.StandardCharsets.UTF_8
import java.time.Instant
import nyctaxi.contract.{Month, QualityFlags, SourceSchema, StorageKey, StorageLayout}
import nyctaxi.shared.{RuntimeVersions, StoredObject}
import org.scalatest.funsuite.AnyFunSuite
import scala.jdk.CollectionConverters._

/** The summary is a published format: field names and order must not drift. */
class MonthSummaryCodecSpec extends AnyFunSuite {
    private val counts = MonthSummary(
        Month("2026-05"),
        SourceSchema.A,
        RowCounts(5L, 3L, 2L),
        QualityFlags.all.map(flag => flag -> (if (flag == "no_usable_trip_information") 2L else 0L)),
        Vector(
            PaymentTypeCoverage(Some(0L), 2L, Vector("trip_distance" -> 1L), Vector("PULocationID" -> 2L)),
            PaymentTypeCoverage(None, 1L, Vector("extra" -> 0L), Vector("DOLocationID" -> 0L))
        )
    )

    private val partition = StorageLayout.quarantine(Month("2026-05"))
    private val record = ValidationRecord(
        counts,
        SourceObject(StorageKey("nyc_raw/yellow_tripdata_2026-05.parquet"), 7L, "a" * 64),
        "b" * 64,
        QuarantinePartition(partition, 2L, Vector(StoredObject(StorageKey(s"${partition}part-0"), 9L))),
        RunContext(RuntimeVersions("21", "2.13.18", "4.2.0"), "local[2]", "http://localhost:9000"),
        Instant.parse("2026-12-07T10:00:00Z")
    )

    private def names(node: JsonNode): Vector[String] = node.fieldNames().asScala.toVector

    test("format version 1 keeps its field names, order, and integer counts") {
        val json = new ObjectMapper().readTree(MonthSummaryCodec.toJson(record))
        assert(names(json) == Vector(
            "formatVersion",
            "contractVersion",
            "sourceMonth",
            "source",
            "reference",
            "rows",
            "flags",
            "coverageByPaymentType",
            "quarantine",
            "runtime",
            "completedAt"
        ))
        assert(json.path("formatVersion").asInt() == 1 && json.path("contractVersion").asInt() == 1)
        assert(json.path("sourceMonth").asText() == "2026-05")
        assert(json.path("source").toString ==
            """{"key":"nyc_raw/yellow_tripdata_2026-05.parquet","bytes":7,""" +
            s""""sha256":"${"a" * 64}","schemaVariant":"A"}""")
        assert(json.path("reference").toString == """{"snapshotId":"20260919T204934Z","lookupKey":""" +
            s""""nyc_reference/tlc/20260919T204934Z/taxi_zone_lookup.csv","lookupSha256":"${"b" * 64}"}""")
        assert(json.path("rows").toString == """{"read":5,"accepted":3,"rejected":2}""")
        assert(names(json.path("flags")) == QualityFlags.all)
        assert(json.path("flags").path("no_usable_trip_information").asLong() == 2L)
        val groups = json.path("coverageByPaymentType").asScala.map(_.toString).toVector
        assert(groups == Vector(
            """{"paymentType":0,"rows":2,"nonNull":{"trip_distance":1},"matchedZones":{"PULocationID":2}}""",
            """{"paymentType":null,"rows":1,"nonNull":{"extra":0},"matchedZones":{"DOLocationID":0}}"""
        ))
        assert(json.path("quarantine").toString ==
            s"""{"partitionKey":"$partition","rows":2,"objects":[{"key":"${partition}part-0","bytes":9}]}""")
        assert(json.path("runtime").toString == """{"spark":"4.2.0","scala":"2.13.18","java":"21",""" +
            """"sparkMaster":"local[2]","endpoint":"http://localhost:9000"}""")
        assert(json.path("completedAt").asText() == "2026-12-07T10:00:00Z")
    }

    test("the published text uses four-space indentation") {
        val lines = new String(MonthSummaryCodec.toJson(record), UTF_8).linesIterator.toVector
        assert(lines.take(2).map(_.takeWhile(_ != ':')) == Vector("{", "    \"formatVersion\" "))
        assert(lines.forall(_.takeWhile(_ == ' ').length % 4 == 0))
    }

    test("a partition that misses rejected rows cannot become a record") {
        intercept[IllegalArgumentException](record.copy(quarantine = record.quarantine.copy(rows = 1L)))
    }
}
