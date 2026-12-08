package nyctaxi.validation

import java.time.Instant
import nyctaxi.contract.{CleanedContract, Month, StorageLayout}
import nyctaxi.shared.{Interrupts, Lake, RuntimeVersions, SparkSessions, VerifiedPartition}
import org.apache.spark.sql.SparkSession
import scala.util.Try
import scala.util.control.NonFatal

/** Shared validation of raw months stored in the lake (interfaces I4 and I5, tasks M3.2 and M3.3).
  *
  * Input: the unchanged raw object of each requested month, and the zone lookup of the pinned snapshot.
  * Output: one quarantine partition and one summary per month. The summary is written last, so its presence
  *   means that the month is complete. With `publishCleaned`, also one cleaned partition and one publication
  *   receipt per month. Without it, `nyc_cleaned/` and the receipts are never touched. Nothing is written to
  *   the warehouse. A line is logged when a month starts and when it ends.
  * Failure: months fail independently. A blocked month changes no object. A month that fails after its old
  *   summary is withdrawn has no summary until a replay succeeds. A cleaned partition that started to change
  *   has no receipt until a run with `publishCleaned` verifies it. An interruption stops the run, which still
  *   reports every requested month.
  */
final class ValidationRunner(
    spark: SparkSession,
    root: String,
    endpoint: String,
    lookupSha256: String = CleanedContract.LookupSha256,
    publishCleaned: Boolean = false,
    redact: String => String = identity,
    log: String => Unit = println
) {
    private val lake = new Lake(root, spark.sparkContext.hadoopConfiguration)
    private val inputs = new MonthInputs(lake, lookupSha256)
    private val summaries = new SummaryStore(lake)
    private val publications = new PublicationStore(lake)

    /** Validates the requested months one at a time.
      * Steps: read zone lookup -> per month (identify source -> adjudicate -> publish).
      */
    def run(months: Vector[Month]): ValidationReport = {
        val locationIds = inputs.readZoneLookup()
        // An interruption stays pending on this thread, so no later month starts.
        ValidationReport(months.map(month =>
            if (Thread.currentThread().isInterrupted) MonthResult(month, MonthResult.NotStarted)
            else validateMonth(month, locationIds)
        ))
    }

    /** Validates one month. The single catch point turning every ending of a month into a logged result. */
    private def validateMonth(month: Month, locationIds: Try[Set[Int]]): MonthResult = {
        log(s"$month: STARTED")
        val result =
            try {
                val zones = locationIds.get
                val source = inputs.identifySource(month)
                val raw = spark.read.parquet(lake.uri(source.key))
                val rows = publish(MonthValidation.adjudicate(raw, month, zones), source)
                MonthResult(month, MonthResult.Ok, describe(month, rows))
            } catch {
                case blocked: BlockedMonthException =>
                    MonthResult(month, MonthResult.Blocked, describe(blocked))
                case error: Exception if Interrupts.caused(error) => interrupted(month)
                case NonFatal(error) => MonthResult(month, MonthResult.Failed, describe(error))
            }
        log(result.toString)
        result
    }

    /** Reads what the lake still holds for the interrupted month, then leaves the interruption pending. */
    private def interrupted(month: Month): MonthResult = {
        // An interrupted thread cannot wait for storage, so the flag is cleared during the check.
        Thread.interrupted()
        val state = summaries.describeInterrupted(month)
        Thread.currentThread().interrupt()
        MonthResult(month, MonthResult.Interrupted, state)
    }

    /** Publishes one adjudicated month from a single evaluation, with its summary last.
      * Steps: summarize -> stage rejected rows -> withdraw old summary -> replace partition -> verify
      *   partition -> write summary.
      * Steps with `publishCleaned`: summarize -> stage rejected rows -> stage accepted rows -> withdraw old
      *   summary, then old receipt -> replace both partitions -> verify both -> write receipt, then summary.
      */
    private def publish(month: AdjudicatedMonth, source: SourceObject): RowCounts =
        month.persisted { rows =>
            val summary = MonthSummary.of(rows)
            val rejected = MonthOutputs.stageRejected(lake, rows, summary.rows.rejected)
            // LIMIT: a failed or interrupted publication can leave cleaned staging files and a pending
            // multipart upload, which a run without `publishCleaned` never removes. They stay outside the
            // dataset until the next run that publishes the month.
            val accepted = Option.when(publishCleaned)(
                MonthOutputs.stageAccepted(lake, rows, summary.rows.accepted)
            )
            withdrawMarkers(month.month)
            rejected.replace()
            accepted.foreach(_.replace())
            val quarantine = rejected.verify()
            val cleaned = accepted.map(_.verify())
            writeMarkers(summary, source, quarantine, cleaned)
            summary.rows
        }

    /** Removes the markers of the partitions about to change. The summary goes first, so an interruption
      * between the two is reported as a month without a summary.
      */
    private def withdrawMarkers(month: Month): Unit = {
        summaries.withdrawSummary(month)
        if (publishCleaned) publications.withdrawReceipt(month)
    }

    /** Certifies the verified partitions. The summary comes last, because it declares the month complete. */
    private def writeMarkers(
        summary: MonthSummary,
        source: SourceObject,
        quarantine: VerifiedPartition,
        cleaned: Option[VerifiedPartition]
    ): Unit = {
        val runtime = RunContext(RuntimeVersions.current, spark.sparkContext.master, endpoint)
        val record = ValidationRecord(summary, source, lookupSha256, quarantine, runtime, Instant.now())
        cleaned.foreach(partition => publications.writeReceipt(PublicationRecord(record, partition)))
        summaries.writeSummary(record)
    }

    /** Row counts and marker keys of a finished month. */
    private def describe(month: Month, rows: RowCounts): String = {
        val validated = s"read ${rows.read}, accepted ${rows.accepted}, rejected ${rows.rejected}, " +
            s"summary ${StorageLayout.validationSummary(month)}"
        if (publishCleaned) s"$validated, publication ${StorageLayout.publicationReceipt(month)}"
        else validated
    }

    /** First line of an error, since Spark appends stack traces to its messages. */
    private def describe(error: Throwable): String =
        redact(
            Option(error.getMessage).flatMap(_.linesIterator.nextOption()).getOrElse(error.getClass.getName)
        )
}

object ValidationRunner {
    /** Runs against the configured bucket with a session that is always stopped, which cancels its jobs. */
    def run(config: ValidationConfig): ValidationReport =
        try {
            val storage = config.storage
            val spark = SparkSessions.open("shared-validation", config.master, storage.hadoop)
            val root = StorageLayout.bucketRoot(storage.bucket)
            try new ValidationRunner(
                    spark,
                    root,
                    storage.endpoint.toString,
                    publishCleaned = config.publishCleaned,
                    redact = storage.redact
                ).run(config.months)
            finally SparkSessions.stop(spark)
        } catch {
            // The run itself reports its interruption, so this one arrived while Spark was starting.
            case error: Exception if Interrupts.caused(error) =>
                ValidationReport(config.months.map(MonthResult(_, MonthResult.NotStarted)))
        }
}
