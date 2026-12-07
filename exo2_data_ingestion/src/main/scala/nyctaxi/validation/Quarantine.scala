package nyctaxi.validation

import nyctaxi.contract.{Month, StorageKey, StorageLayout}
import nyctaxi.shared.{Lake, StoredObject}
import org.apache.spark.sql.SparkSession

/** Public quarantine partition of one month after its last check. */
final case class QuarantinePartition(key: StorageKey, rows: Long, objects: Vector[StoredObject])

/** Quarantine of rejected rows (interface I5, contract section "Layout and Replay").
  *
  * Input: an adjudicated month and its number of rejected rows.
  * Output: the Parquet files of `source_month=YYYY-MM/`, without a `source_month` column because the
  *   partition path carries it. A month without rejected rows holds one file with a schema and no row.
  * Failure: a wrong row count or inventory throws. Before `replace`, the public partition is untouched.
  *   After it, the partition can be incomplete, and the month has no summary until a replay succeeds.
  */
final class Quarantine(spark: SparkSession, lake: Lake) {
    /** Staged files sit one level below the working directory, because Spark warns on a path named `_*`. */
    private def staged(month: Month): StorageKey =
        StorageKey(s"${StorageLayout.quarantineStaging(month)}yellow_tripdata/")

    /** Writes the rejected rows outside the dataset and reads them back before anything is replaced. */
    def stage(month: AdjudicatedMonth, rows: Long): Unit = {
        // A run that stopped early leaves files here, which must not reach the partition.
        lake.removeDirectory(StorageLayout.quarantineStaging(month.month))
        month.rejected.drop("source_month").write
            .option("mapreduce.fileoutputcommitter.marksuccessfuljobs", "false")
            .parquet(lake.uri(staged(month.month)))
        checkRows(staged(month.month), rows)
    }

    /** Replaces the public partition of one month by its staged files, and returns the files it must hold. */
    def replace(month: Month): Vector[StoredObject] = {
        // LIMIT: one writer per month at a time. Two concurrent runs of a month share the staging directory
        // and the partition, so one of them can fail or publish files that its summary does not list.
        val partition = StorageLayout.quarantine(month)
        val files = lake.list(staged(month))
        // LIMIT: S3 has no atomic directory replacement. Between this removal and the new summary, a reader
        // can see an empty or partial partition, so it must check that the summary exists.
        lake.remove(lake.list(partition).map(_.key))
        val moved = files.map(file =>
            file.copy(key = StorageKey(partition.value + file.key.value.stripPrefix(staged(month).value)))
        )
        files.zip(moved).foreach { case (from, to) => lake.move(from.key, to.key) }
        lake.removeDirectory(StorageLayout.quarantineStaging(month))
        moved
    }

    /** Reads the public partition back and requires the moved files and nothing else. */
    def verify(month: Month, expected: Vector[StoredObject], rows: Long): QuarantinePartition = {
        val partition = StorageLayout.quarantine(month)
        val objects = lake.list(partition)
        require(objects == expected, s"$partition holds unexpected or missing files")
        checkRows(partition, rows)
        QuarantinePartition(partition, rows, objects)
    }

    /** Counts decoded rows. Converting to an RDD reads every column, while a SQL count reads only footers. */
    private def checkRows(directory: StorageKey, expected: Long): Unit = {
        val actual = spark.read.parquet(lake.uri(directory)).rdd.count()
        require(actual == expected, s"$directory holds $actual rows instead of $expected")
    }
}
