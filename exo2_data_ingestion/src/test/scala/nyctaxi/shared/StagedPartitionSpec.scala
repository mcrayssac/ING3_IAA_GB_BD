package nyctaxi.shared

import nyctaxi.contract.StorageKey
import org.apache.spark.sql.DataFrame
import org.scalatest.funsuite.AnyFunSuite

/** The one implementation of stage, replace, and verify behind the quarantine and the cleaned rows. */
class StagedPartitionSpec extends AnyFunSuite with LocalSpark {
    private val staging = StorageKey("set/_staging_2026-06/")
    private val directory = StorageKey(s"${staging}yellow_tripdata/")
    private val partition = StorageKey("set/yellow_tripdata/source_month=2026-06/")

    private def newLake(): Lake =
        new Lake(
            TemporaryDirectory.create("staged-partition-").toUri.toString,
            spark.sparkContext.hadoopConfiguration
        )

    private def ids(count: Long): DataFrame = spark.range(count).selectExpr("id", "array('a') AS flags")

    private def stage(lake: Lake, count: Long): StagedPartition =
        StagedPartition.stage(lake, ids(count), count, staging, partition)

    private def keys(lake: Lake): Vector[String] = lake.list(StorageKey("set/")).map(_.key.value)

    test("staging refuses a row count that differs from the expected one, before the partition changes") {
        val lake = newLake()
        val error = intercept[IllegalArgumentException](
            StagedPartition.stage(lake, ids(1L), 2L, staging, partition)
        )
        assert(error.getMessage.contains(s"$directory holds 1 rows instead of 2"))
        assert(keys(lake).nonEmpty && keys(lake).forall(_.startsWith(directory.value)))
    }

    test("the read-back compares names, order, and types, and ignores nullability") {
        val lake = newLake()
        stage(lake, 2L)
        // `id` and `flags` are never NULL in the written rows, while Parquet reads them back as nullable.
        assert(ids(2L).schema != spark.read.parquet(lake.uri(directory)).schema)
        StagedPartition.checkContent(lake, directory, ids(2L), 2L)
        val drifted = Vector("id AS ID, flags", "flags, id", "CAST(id AS INT) AS id, flags", "id")
        for (columns <- drifted) withClue(columns) {
            val expected = ids(2L).selectExpr(columns.split(", ").toIndexedSeq: _*)
            val error = intercept[IllegalArgumentException](
                StagedPartition.checkContent(lake, directory, expected, 2L)
            )
            assert(error.getMessage.contains("instead of struct<"))
        }
    }

    test("the replaced partition holds the staged files only, and one without rows when there is none") {
        for (count <- Vector(0L, 3L)) withClue(s"$count rows: ") {
            val lake = newLake()
            lake.write(StorageKey(s"${partition}part-old.parquet"), Array(1.toByte))
            lake.write(StorageKey(s"${partition}nested/part-old.parquet"), Array(1.toByte))
            lake.write(StorageKey(s"${directory}part-left.parquet"), Array(1.toByte))
            val staged = stage(lake, count)
            staged.replace()
            val verified = staged.verify()
            assert(verified == VerifiedPartition(partition, count, lake.list(partition)))
            assert(verified.objects.map(_.key.value) == keys(lake) &&
                !keys(lake).exists(_.contains("part-old")))
            assert(count > 0L || verified.objects.size == 1)
            assert(spark.read.parquet(lake.uri(partition)).count() == count)
        }
    }

    test("a staging directory that was emptied or altered never costs the current partition") {
        val lake = newLake()
        val current = StorageKey(s"${partition}part-current.parquet")
        lake.write(current, Array(1.toByte))
        val emptied = stage(lake, 1L)
        lake.remove(lake.list(directory).map(_.key))
        intercept[IllegalArgumentException](emptied.replace())
        assert(keys(lake) == Vector(current.value))
        val altered = stage(lake, 1L)
        lake.write(StorageKey(s"${directory}part-late.parquet"), Array(1.toByte))
        assert(intercept[IllegalArgumentException](altered.replace()).getMessage
            .contains(s"$directory no longer holds the checked files"))
        assert(lake.list(partition).map(_.key) == Vector(current))
    }

    test("verification refuses an extra or missing file") {
        val lake = newLake()
        val staged = stage(lake, 1L)
        staged.replace()
        val late = StorageKey(s"${partition}part-late.parquet")
        lake.write(late, Array(1.toByte))
        intercept[IllegalArgumentException](staged.verify())
        lake.remove(Vector(late))
        assert(staged.verify().rows == 1L)
        lake.remove(lake.list(partition).map(_.key))
        intercept[IllegalArgumentException](staged.verify())
    }
}
