package nyctaxi.validation

import java.nio.file.Files
import nyctaxi.contract.{Month, PublishedRow, SourceSchema, StorageKey, StorageLayout}
import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.types.{DecimalType, StringType, TimestampNTZType}
import org.scalatest.funsuite.AnyFunSuite
import scala.jdk.CollectionConverters._

/** The whole flow with `publishCleaned`: what readers find, what certifies it, and what a replay replaces. */
class CleanedPublicationSpec extends AnyFunSuite with LakeFixtures {
    private val columns = PublishedRow.schema.fieldNames.toVector
    private val mayRows = Seq(ordinary(may), unusable, ordinary(may))
    // The last row was picked up in May, and still belongs to the June file.
    private val lateRow = trip("tpep_pickup_datetime" -> at("2026-05-31T23:50:00"))
    private val juneRows = Seq(trip(), trip(), unusable, lateRow)

    private def published(): LocalLake = {
        val lake = new LocalLake(may -> mayRows, june -> juneRows)
        assert(lake.publish(may, june).success)
        lake
    }

    private def dataset(lake: LocalLake): DataFrame =
        spark.read.parquet(StorageLayout.uri(lake.root, StorageKey("nyc_cleaned/yellow_tripdata/")))

    private def partition(lake: LocalLake, month: Month): DataFrame =
        spark.read.parquet(StorageLayout.uri(lake.root, StorageLayout.cleaned(month)))

    /** Rows with their number of occurrences, so a lost or added duplicate is a difference. */
    private def multiset(rows: DataFrame): Map[Row, Int] =
        rows.collect().toVector.groupMapReduce(identity)(_ => 1)(_ + _)

    private def cleanedFiles(lake: LocalLake, month: Month): Map[String, String] =
        lake.outputs(month).filter(_._1.startsWith("nyc_cleaned/"))

    test("readers find every accepted row and only them, with the published names, types, and values") {
        val lake = published()
        val files = cleanedFiles(lake, may).keySet ++ cleanedFiles(lake, june).keySet
        assert(files.nonEmpty &&
            files.forall(_.startsWith("nyc_cleaned/yellow_tripdata/source_month=2026-0")))
        for (file <- files) withClue(file) {
            val physical = spark.read.parquet(StorageLayout.uri(lake.root, StorageKey(file)))
            assert(physical.columns.toVector == columns.init && physical.columns.length == 23)
        }
        val all = dataset(lake)
        assert(all.columns.toVector == columns && all.columns.length == 24)
        assert(all.schema("source_month").dataType == StringType)
        for (field <- Seq("tpep_pickup_datetime", "tpep_dropoff_datetime"))
            assert(all.schema(field).dataType == TimestampNTZType)
        assert(PublishedRow.amounts.size == 10 && columns.contains("airport_fee"))
        assert(PublishedRow.amounts.forall(all.schema(_).dataType == DecimalType(12, 2)))

        val expected = MonthValidation.adjudicate(raw(mayRows, SourceSchema.A), may, locationIds).accepted
            .union(MonthValidation.adjudicate(raw(juneRows), june, locationIds).accepted)
        val rows = multiset(all)
        assert(rows == multiset(expected))
        // Two identical rows per month, and the row that June reports with a May pickup.
        assert(rows.values.toVector.sorted == Vector(1, 2, 2))
        val late = all.filter(col("tpep_pickup_datetime") < "2026-06-01" && col("source_month") === "2026-06")
        assert(late.select("quality_flags").head().getSeq[String](0) == Seq("pickup_outside_source_month"))
        assert(all.filter(col("source_month") === "2026-05").select("request_source").distinct().collect()
            .toSeq == Seq(Row(null)))
        assert(all.filter(col("quality_flags").isNull).isEmpty)
    }

    test("the receipt lists the exact public files and agrees with the summary of the same run") {
        val lake = new LocalLake(june -> juneRows)
        val report = lake.publish(june)
        assert(report.results.map(_.toString) == Vector("2026-06: OK read 4, accepted 3, rejected 1, " +
            "summary nyc_metadata/tlc/validation/v1/source_month=2026-06/summary.json, " +
            "publication nyc_metadata/tlc/cleaned/v1/source_month=2026-06/publication.json"))
        val (summary, receipt) = (lake.summary(june).get, lake.receipt(june).get)
        for (field <- Seq("contractVersion", "sourceMonth", "source", "reference", "runtime", "completedAt"))
            assert(receipt.path(field) == summary.path(field))
        assert(receipt.path("rows").path("accepted") == summary.path("rows").path("accepted"))
        assert(receipt.path("cleaned").path("rows").asLong() == 3L)
        assert(receipt.path("cleaned").path("partitionKey").asText() == StorageLayout.cleaned(june).value)
        val listed = receipt.path("cleaned").path("objects").elements().asScala
            .map(file => file.path("key").asText() -> file.path("bytes").asLong()).toMap
        assert(listed == cleanedFiles(lake, june).map { case (name, _) =>
            name -> Files.size(lake.directory.resolve(name))
        })
    }

    test("a run that only validates creates no cleaned object and leaves a published month as it was") {
        val unpublished = new LocalLake(june -> juneRows)
        assert(unpublished.run(june).success && unpublished.receipt(june).isEmpty)
        assert(!Files.exists(unpublished.directory.resolve("nyc_cleaned")))

        val lake = published()
        def certified = lake.outputs(june).filter(_._1.contains("cleaned"))
        val before = certified
        assert(before.size == cleanedFiles(lake, june).size + 1)
        assert(lake.run(june).success && certified == before)
    }

    test("a replay gives the same rows without older files and leaves the other month alone") {
        val lake = published()
        val witness = lake.outputs(may)
        val (files, rows) = (cleanedFiles(lake, june).keySet, multiset(partition(lake, june)))
        assert(lake.publish(june).success)
        assert(multiset(partition(lake, june)) == rows && rows.values.sum == 3)
        assert(cleanedFiles(lake, june).keySet.intersect(files).isEmpty)
        assert(lake.outputs(may) == witness)
    }

    test("a replay that accepts no row replaces the older rows by one file with the published columns") {
        val lake = published()
        val witness = lake.outputs(may)
        lake.putRaw(june, Seq(unusable, unusable))
        assert(lake.publish(june).success)
        val empty = partition(lake, june)
        assert(empty.isEmpty && empty.columns.toVector == columns.init)
        assert(cleanedFiles(lake, june).size == 1)
        assert(dataset(lake).columns.toVector == columns && dataset(lake).count() == 2L)
        val quarantine = spark.read.parquet(StorageLayout.uri(lake.root, StorageLayout.quarantine(june)))
        assert(quarantine.count() == 2L)
        val receipt = lake.receipt(june).get
        assert(receipt.path("rows").path("accepted").asLong(-1L) == 0L)
        assert(receipt.path("cleaned").path("rows").asLong(-1L) == 0L)
        assert(receipt.path("cleaned").path("objects").size() == 1)
        assert(lake.outputs(may) == witness)
    }
}
