package nyctaxi.validation

import java.nio.file.Files
import nyctaxi.contract.{Month, SourceSchema, StorageKey, StorageLayout}
import nyctaxi.shared.Digest
import org.apache.spark.sql.Row
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.types.{ArrayType, StringType, StructType}
import org.scalatest.funsuite.AnyFunSuite
import scala.jdk.CollectionConverters._

/** The whole flow on a local lake: what is published, what is blocked, and what a replay replaces. */
class ValidationRunnerSpec extends AnyFunSuite with LakeFixtures {
    private def quarantined(lake: LocalLake, month: Month) =
        spark.read.parquet(StorageLayout.uri(lake.root, StorageLayout.quarantine(month)))

    test(
        "a month publishes its rejected rows and a summary that describes exactly what was read and written"
    ) {
        val lake = new LocalLake(may -> Seq(ordinary(may), unusable, ordinary(may)))
        val inputs = lake.snapshot
        val report = lake.run(may)
        assert(report.success && report.results.map(_.toString) == Vector("2026-05: OK read 3, accepted 2, " +
            "rejected 1, summary nyc_metadata/tlc/validation/v1/source_month=2026-05/summary.json"))
        // A variant A row keeps its 20 source columns and types, without request_source or source_month.
        val rejected = quarantined(lake, may)
        assert(rejected.schema ==
            SourceSchema.A.schema.add("rejection_reasons", ArrayType(StringType)))
        val values = SourceSchema.A.schema.fieldNames.toSeq.map(unusable.getOrElse(_, null))
        val reasons =
            Seq("negative:trip_distance", "no_usable_trip_information", "unrecognized_zone:DOLocationID")
        assert(rejected.collect().toSeq == Seq(Row.fromSeq(values :+ reasons)))

        val summary = lake.summary(may).get
        val source = Files.readAllBytes(lake.path(StorageLayout.rawTrip(may)))
        assert(summary.path("source").path("bytes").asLong() == source.length)
        assert(summary.path("source").path("sha256").asText() == Digest.sha256(source))
        assert(summary.path("source").path("schemaVariant").asText() == "A")
        assert(summary.path("rows").toString == """{"read":3,"accepted":2,"rejected":1}""")
        assert(summary.path("flags").path("negative:trip_distance").asLong() == 1L)
        val objects = summary.path("quarantine").path("objects").elements().asScala.toVector
        val written = objects.map(_.path("key").asText())
        assert(objects.map(_.path("bytes").asLong()) ==
            written.map(key => Files.size(lake.directory.resolve(key))))
        // Nothing else was created, and the inputs kept their bytes.
        assert(lake.snapshot.keySet == inputs.keySet ++ written + StorageLayout.validationSummary(may).value)
        assert(inputs.forall { case (name, hash) => lake.snapshot(name) == hash })
    }

    test("every blocking cause changes no object, for the blocked month and for a witness month") {
        val causes = Vector[(String, LocalLake => ValidationReport)](
            "Missing raw object nyc_raw/yellow_tripdata_2026-06.parquet" -> { lake =>
                Files.delete(lake.path(StorageLayout.rawTrip(june)))
                lake.run(june)
            },
            "request_source string missing" -> { lake =>
                lake.put(StorageLayout.rawTrip(june), parquet(Seq(ordinary(june)), SourceSchema.A))
                lake.run(june)
            },
            "Zone lookup rejected: missing nyc_reference/tlc/20260919T204934Z/taxi_zone_lookup.csv" -> {
                lake =>
                    Files.delete(lake.path(StorageLayout.zoneLookup))
                    lake.run(june, may)
            },
            // The production default expects the official lookup, so the generated one is refused.
            "instead of 1a99e105092230f8620f301edcca7f80d3080642ff404d28ed957d3fa222c8ed" -> { lake =>
                new ValidationRunner(spark, lake.root, "http://test").run(Vector(june, may))
            },
            "LocationID 132 occurs more than once" -> { lake =>
                val repeated = lookup ++ "132,\"Queens\"\r\n".getBytes
                lake.put(StorageLayout.zoneLookup, repeated)
                lake.run(Digest.sha256(repeated), june, may)
            }
        )
        val rows = Seq(ordinary(june), unusable)
        for ((reason, breakAndRun) <- causes) withClue(reason) {
            val lake = new LocalLake(may -> Seq(ordinary(may), unusable), june -> rows)
            assert(lake.run(may, june).success)
            // Leftovers of an interrupted run are not this run's to remove either.
            lake.put(StorageKey("nyc_quarantine/_staging_2026-06/part-old"), Array(1.toByte))
            val before = lake.outputs(june) ++ lake.outputs(may)
            val report = breakAndRun(lake)
            assert(!report.success && report.results.forall(_.status == "BLOCKED"))
            assert(report.results.forall(_.message.contains(reason)))
            assert(lake.outputs(june) ++ lake.outputs(may) == before)
        }
    }

    test("a replay without rejected rows leaves one file without rows, and no older part") {
        val lake = new LocalLake(may -> Seq(ordinary(may), unusable), june -> Seq(ordinary(june), unusable))
        assert(lake.run(may, june).success && quarantined(lake, june).count() == 1L)
        val witness = lake.outputs(may)
        val older = lake.outputs(june)
        lake.putRaw(june, Seq(ordinary(june)))
        assert(lake.run(june).success)
        val replayed = lake.outputs(june)
        assert(replayed.size == 2 && replayed.values.toSet.intersect(older.values.toSet).isEmpty)
        assert(quarantined(lake, june).isEmpty)
        assert(quarantined(lake, june).schema ==
            SourceSchema.B.schema.add("rejection_reasons", ArrayType(StringType)))
        val summary = lake.summary(june).get
        assert(summary.path("rows").path("rejected").asLong(-1L) == 0L)
        assert(summary.path("quarantine").path("rows").asLong(-1L) == 0L)
        assert(summary.path("quarantine").path("objects").size() == 1)
        assert(lake.outputs(may) == witness)
    }

    test("a replay of unchanged data gives the same counts and content") {
        val lake = new LocalLake(june -> Seq(ordinary(june), unusable, unusable))
        def result = {
            val stable = Vector("source", "reference", "rows", "flags", "coverageByPaymentType")
            (stable.map(lake.summary(june).get.path(_)), quarantined(lake, june).collect().toSeq)
        }
        assert(lake.run(june).success)
        val first = result
        assert(lake.run(june).success && result == first && first._2.size == 2)
    }

    test("months of both variants are read together from the quarantine root") {
        val lake =
            new LocalLake(may -> Seq(unusable), june -> Seq(unusable + ("request_source" -> "A"), unusable))
        assert(lake.run(may, june).success)
        val root =
            StorageLayout.uri(lake.root, StorageKey("nyc_quarantine/yellow_tripdata/"))
        val all = spark.read.option("mergeSchema", "true").parquet(root)
        assert(all.columns.toSet ==
            SourceSchema.B.schema.fieldNames.toSet ++ Set("source_month", "rejection_reasons"))
        assert(all.columns.length == 23 && all.schema("source_month").dataType == StringType)
        val found = all.select("source_month", "request_source", "VendorID").orderBy(
            col("source_month"),
            col("request_source").desc
        )
        assert(found.collect().toSeq ==
            Seq(Row("2026-05", null, 2), Row("2026-06", "A", 2), Row("2026-06", null, 2)))
        // The documented contract order of the quarantine row, for a reader that needs it.
        val ordered = SourceSchema.B.schema.fieldNames.toSeq ++ Seq("source_month", "rejection_reasons")
        assert(StructType(all.select(ordered.map(col): _*).schema.take(21)) == SourceSchema.B.schema)
    }
}
