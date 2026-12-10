package nyctaxi.shared

import nyctaxi.contract.StorageKey
import org.apache.spark.sql.DataFrame

/** Public partition after its last check. */
final case class VerifiedPartition(key: StorageKey, rows: Long, objects: Vector[StoredObject])

/** Files prepared outside a dataset, ready to replace one of its partitions (interface I5).
  *
  * Input: the rows of the partition, their expected number, a working directory, and the partition prefix.
  * Output: the Parquet files of the partition and nothing else. Without rows, one file holds the schema.
  * Failure: a wrong row count, column, or inventory throws. Before `replace`, the public partition is
  *   untouched. After it, the partition can be incomplete, so the caller withdraws the marker that certifies
  *   the partition before `replace` and writes a new one after `verify`.
  */
final class StagedPartition private (
    lake: Lake,
    data: DataFrame,
    rows: Long,
    staging: StorageKey,
    partition: StorageKey,
    files: Vector[StoredObject]
) {
    import StagedPartition.{checkContent, directory}

    /** The staged files under their public keys. */
    private val published = files.map(file =>
        file.copy(key = StorageKey(partition.value + file.key.value.stripPrefix(directory(staging).value)))
    )

    /** Replaces the public partition by the staged files. */
    def replace(): Unit = {
        // Without this check, a staging directory emptied meanwhile would cost readers the current partition.
        require(
            files.nonEmpty && lake.list(directory(staging)) == files,
            s"${directory(staging)} no longer holds the checked files"
        )
        // LIMIT: one writer per month at a time. Two concurrent runs of a month share the staging directory
        // and the partition, so one or both can fail, or publish files that the markers do not list.
        // LIMIT: S3 has no atomic directory replacement. Between this removal and the new marker, a reader
        // can see an empty or partial partition, so it must check that the marker exists.
        lake.remove(lake.list(partition).map(_.key))
        files.zip(published).foreach { case (from, to) => lake.move(from.key, to.key) }
        lake.removeDirectory(staging)
    }

    /** Reads the public partition back and requires the moved files and nothing else. */
    def verify(): VerifiedPartition = {
        val objects = lake.list(partition)
        require(objects == published, s"$partition holds unexpected or missing files")
        checkContent(lake, partition, data, rows)
        VerifiedPartition(partition, rows, objects)
    }
}

object StagedPartition {
    /** Staged files sit one level below the working directory, because Spark warns on a path named `_*`. */
    private def directory(staging: StorageKey): StorageKey = StorageKey(s"${staging}yellow_tripdata/")

    /** Writes the rows outside the dataset and reads them back before anything is replaced. */
    def stage(
        lake: Lake,
        data: DataFrame,
        rows: Long,
        staging: StorageKey,
        partition: StorageKey
    ): StagedPartition = {
        // A run that stopped early leaves files here, which must not reach the partition.
        lake.removeDirectory(staging)
        data.write
            .option("mapreduce.fileoutputcommitter.marksuccessfuljobs", "false")
            .parquet(lake.uri(directory(staging)))
        checkContent(lake, directory(staging), data, rows)
        new StagedPartition(lake, data, rows, staging, partition, lake.list(directory(staging)))
    }

    /** Requires the column names, order, and types of `data`, then the expected number of decoded rows. */
    private[shared] def checkContent(
        lake: Lake,
        directory: StorageKey,
        data: DataFrame,
        expected: Long
    ): Unit = {
        val stored = data.sparkSession.read.parquet(lake.uri(directory))
        require(
            columns(stored) == columns(data),
            s"$directory holds columns ${stored.schema.catalogString} instead of ${data.schema.catalogString}"
        )
        // Converting to an RDD reads every column, while a SQL count reads only footers.
        val actual = stored.rdd.count()
        require(actual == expected, s"$directory holds $actual rows instead of $expected")
    }

    /** Spark reads every Parquet column back as nullable, so nullability is left out of the comparison. */
    private def columns(data: DataFrame): Seq[(String, String)] =
        data.schema.fields.toSeq.map(field => field.name -> field.dataType.catalogString)
}
