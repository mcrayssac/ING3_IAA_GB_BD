package nyctaxi.validation

import nyctaxi.contract.{Month, PublishedRow, SchemaVariant}
import nyctaxi.shared.Interrupts
import nyctaxi.validation.WorkingRow.{Accepted, Source}
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions.col
import org.apache.spark.storage.StorageLevel

/** One source month after its single adjudication, the in-memory interface between the validation and its
  * consumers (interfaces I5 and I7, task M3.2).
  *
  * Input: the relation built by `MonthValidation.adjudicate`, one row per source row.
  * Output: the accepted and rejected views, two complementary filters over the same relation.
  * Failure: a view whose columns drift from the contract fails the analysis of the plan.
  */
final case class AdjudicatedMonth(month: Month, variant: SchemaVariant, rows: DataFrame) {
    /** The 24 published columns of the accepted rows, in contract order and with contract types. */
    def accepted: DataFrame = rows
        .filter(col(Accepted))
        .select(PublishedRow.schema.fieldNames.toSeq.map(col): _*)
        .to(PublishedRow.schema)

    /** The unchanged source columns of the rejected rows, then `source_month` and `rejection_reasons`. */
    def rejected: DataFrame = rows
        .filter(!col(Accepted))
        .select(col(s"$Source.*"), col("source_month"), col("quality_flags").as("rejection_reasons"))

    /** Runs every consumer against one persisted evaluation, then releases it even after a failure.
      * The first action evaluates the month, and the partitions that do not fit in memory go to disk.
      */
    def persisted[A](consumers: AdjudicatedMonth => A): A = {
        // LIMIT: losing an executor loses its cached partitions. Spark then evaluates them again from the raw
        // file, with the same result because every block is deterministic.
        // LIMIT: source and published values are both cached. With a 1 GB heap, the 4.1 million rows of May
        // 2026 take 1.3 GB of local disk, so each executor needs free space for its share.
        rows.persist(StorageLevel.MEMORY_AND_DISK)
        try consumers(this)
        catch {
            // The interrupted job still runs, and a blocking release would wait for the blocks of its tasks.
            case error: Throwable if Interrupts.caused(error) =>
                rows.sparkSession.sparkContext.cancelAllJobs()
                rows.unpersist(blocking = false)
                throw error
        } finally rows.unpersist(blocking = true)
    }
}
