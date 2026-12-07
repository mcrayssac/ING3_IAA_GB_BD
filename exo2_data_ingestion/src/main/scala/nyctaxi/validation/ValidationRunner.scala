package nyctaxi.validation

import java.time.Instant
import nyctaxi.contract.{CleanedContract, Month, StorageLayout}
import nyctaxi.shared.{Digest, Interrupts, Lake, RuntimeVersions, SparkSessions}
import org.apache.spark.sql.SparkSession
import scala.util.{Failure, Success, Try}
import scala.util.control.NonFatal

/** Shared validation of raw months stored in the lake (interfaces I4 and I5, task M3.2).
  *
  * Input: the unchanged raw object of each requested month, and the zone lookup of the pinned snapshot.
  * Output: one quarantine partition and one summary per month. The summary is written last, so its presence
  *   means that the month is complete. Nothing is written to `nyc_cleaned/` or to the warehouse.
  *   A line is logged when a month starts and when it ends.
  * Failure: months fail independently. A blocked month changes no object. A month that fails after its old
  *   summary is withdrawn has no summary until a replay succeeds. An interruption stops the run, which still
  *   reports every requested month.
  */
final class ValidationRunner(
    spark: SparkSession,
    root: String,
    endpoint: String,
    lookupSha256: String = CleanedContract.LookupSha256,
    redact: String => String = identity,
    log: String => Unit = println
) {
    private val lake = new Lake(root, spark.sparkContext.hadoopConfiguration)
    private val summaries = new SummaryStore(lake)
    private val quarantine = new Quarantine(spark, lake)

    /** Validates the requested months one at a time.
      * Steps: read zone lookup -> per month (identify source -> adjudicate -> publish).
      */
    def run(months: Vector[Month]): ValidationReport = {
        val locationIds = readZoneLookup()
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
                val source = identifySource(month)
                val raw = spark.read.parquet(lake.uri(source.key))
                val rows = publish(MonthValidation.adjudicate(raw, month, zones), source)
                val counts = s"read ${rows.read}, accepted ${rows.accepted}, rejected ${rows.rejected}"
                MonthResult(
                    month,
                    MonthResult.Ok,
                    s"$counts, summary ${StorageLayout.validationSummary(month)}"
                )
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
      */
    private def publish(month: AdjudicatedMonth, source: SourceObject): RowCounts =
        month.persisted { rows =>
            val summary = MonthSummary.of(rows)
            val rejected = summary.rows.rejected
            quarantine.stage(rows, rejected)
            summaries.withdrawSummary(month.month)
            val files = quarantine.replace(month.month)
            val partition = quarantine.verify(month.month, files, rejected)
            val runtime = RunContext(RuntimeVersions.current, spark.sparkContext.master, endpoint)
            summaries.writeSummary(
                ValidationRecord(summary, source, lookupSha256, partition, runtime, Instant.now())
            )
            summary.rows
        }

    /** Reads and verifies the zone lookup once per run. A failure is kept, because it ends every month. */
    private def readZoneLookup(): Try[Set[Int]] =
        try {
            val key = StorageLayout.zoneLookup
            val bytes = lake.read(key)(_.readAllBytes())
                .getOrElse(throw new BlockedMonthException(s"Zone lookup rejected: missing $key"))
            Success(ZoneLookup.locationIds(bytes, lookupSha256))
        } catch {
            case error: Exception =>
                // No month is running yet, so an interruption only has to stay pending.
                if (Interrupts.caused(error)) Thread.currentThread().interrupt()
                Failure(error)
        }

    /** Measures the exact raw object of a month, which must exist. `data/raw/` is never read. */
    private def identifySource(month: Month): SourceObject = {
        val key = StorageLayout.rawTrip(month)
        // LIMIT: the checksum is recorded, not compared with the exo1 trip pins, which live in the other
        // module. Interface I3 guarantees that an accepted raw object never changes, so this read and the
        // Spark read see the same bytes.
        val (bytes, sha256) = lake.read(key)(Digest.stream)
            .getOrElse(throw new BlockedMonthException(s"Missing raw object $key"))
        SourceObject(key, bytes, sha256)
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
            try new ValidationRunner(spark, root, storage.endpoint.toString, redact = storage.redact)
                    .run(config.months)
            finally SparkSessions.stop(spark)
        } catch {
            // The run itself reports its interruption, so this one arrived while Spark was starting.
            case error: Exception if Interrupts.caused(error) =>
                ValidationReport(config.months.map(MonthResult(_, MonthResult.NotStarted)))
        }
}
