package nyctaxi.validation

import com.fasterxml.jackson.databind.ObjectMapper
import java.nio.charset.StandardCharsets.UTF_8
import java.time.Instant
import nyctaxi.contract.{Month, QualityFlags, SourceSchema, StorageKey, StorageLayout}
import nyctaxi.shared.{RuntimeVersions, StoredObject, VerifiedPartition}
import org.scalatest.funsuite.AnyFunSuite
import scala.jdk.CollectionConverters._

/** The receipt is a published format: field names and order must not drift. */
class PublicationReceiptCodecSpec extends AnyFunSuite {
    private val month = Month("2026-05")
    private val partition = StorageLayout.cleaned(month)
    private val record = PublicationRecord(
        ValidationRecord(
            MonthSummary(
                month,
                SourceSchema.A,
                RowCounts(5L, 3L, 2L),
                QualityFlags.all.map(flag =>
                    flag -> (if (flag == QualityFlags.NoUsableTripInformation) 2L else 0L)
                ),
                Vector(PaymentTypeCoverage(Some(1L), 3L, Vector.empty, Vector.empty))
            ),
            SourceObject(StorageKey("nyc_raw/yellow_tripdata_2026-05.parquet"), 7L, "a" * 64),
            "b" * 64,
            VerifiedPartition(StorageLayout.quarantine(month), 2L, Vector.empty),
            RunContext(RuntimeVersions("21", "2.13.18", "4.2.0"), "local[2]", "http://localhost:9000"),
            Instant.parse("2026-12-08T10:00:00Z")
        ),
        VerifiedPartition(partition, 3L, Vector(StoredObject(StorageKey(s"${partition}part-0"), 9L)))
    )

    test("format version 1 keeps its field names, order, and values") {
        val json = new ObjectMapper().readTree(PublicationReceiptCodec.toJson(record))
        val expected = Vector(
            "formatVersion" -> "1",
            "contractVersion" -> "1",
            "sourceMonth" -> "\"2026-05\"",
            "source" ->
                ("""{"key":"nyc_raw/yellow_tripdata_2026-05.parquet","bytes":7,""" +
                    s""""sha256":"${"a" * 64}","schemaVariant":"A"}"""),
            "reference" ->
                ("""{"snapshotId":"20260919T204934Z","lookupKey":""" +
                    """"nyc_reference/tlc/20260919T204934Z/taxi_zone_lookup.csv",""" +
                    s""""lookupSha256":"${"b" * 64}"}"""),
            "rows" -> """{"accepted":3}""",
            "cleaned" ->
                (s"""{"partitionKey":"$partition","rows":3,""" +
                    s""""objects":[{"key":"${partition}part-0","bytes":9}]}"""),
            "runtime" ->
                ("""{"spark":"4.2.0","scala":"2.13.18","java":"21",""" +
                    """"sparkMaster":"local[2]","endpoint":"http://localhost:9000"}"""),
            "completedAt" -> "\"2026-12-08T10:00:00Z\""
        )
        val fields = json.fieldNames().asScala.toVector
        assert(fields.map(name => name -> json.path(name).toString) == expected)
    }

    test("the published text uses four-space indentation") {
        val lines = new String(PublicationReceiptCodec.toJson(record), UTF_8).linesIterator.toVector
        assert(lines.take(2) == Vector("{", "    \"formatVersion\" : 1,"))
        assert(lines.forall(_.takeWhile(_ == ' ').length % 4 == 0))
    }

    test("a partition that does not hold exactly the accepted rows cannot become a record") {
        for (rows <- Vector(2L, 4L))
            intercept[IllegalArgumentException](record.copy(cleaned = record.cleaned.copy(rows = rows)))
    }
}
