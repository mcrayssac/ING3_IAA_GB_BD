package nyctaxi.direct

import java.net.URI
import java.time.Instant
import nyctaxi.contract.{Month, StorageKey, StorageLayout, TripPin, TripPins}
import nyctaxi.shared.{
    HttpDownload, Interrupts, ItemResult, ObjectPublisher, ObjectStore, Payload, RemoteVerifier,
    RuntimeVersions, S3aObjectStore, SparkRemoteVerifier, StorageAccessFailure, StorageFailures,
    StorageOperations, StoragePolicy, Verification
}
import scala.util.Using
import scala.util.control.NonFatal

/** Per-month results and, for a fully verified run, the key of its receipt. */
final case class DirectReport(results: Vector[ItemResult], receipt: Option[StorageKey]) {
    def success: Boolean = results.forall(_.success) && receipt.nonEmpty
}

/** One processed month: its result and, once accepted, its receipt entry. */
private final case class DirectItem(result: ItemResult, entry: Option[DirectEntry])

/** Direct retrieval of TLC trip files into RustFS, without local staging (interfaces I1 and I3, task M2.4).
  *
  * Input: selected months, their pins, and the official TLC URLs. No RAW_DIR, sidecar, or lock is used.
  * Output: unchanged trip files under nyc_raw/, then one receipt under nyc_metadata/tlc/direct-runs/.
  * Failure: months fail independently. The run fails and writes no receipt when any month fails.
  *   Access denial and interruption stop the whole run.
  */
final class DirectRunner(
    store: ObjectStore,
    verifier: RemoteVerifier,
    http: HttpDownload,
    pins: Month => TripPin = TripPins.of,
    source: Month => URI = StorageLayout.tripSource,
    policy: StoragePolicy = StoragePolicy(),
    log: String => Unit = println
) {
    // LIMIT: one operation deadline (5 minutes by default) covers the GET, the upload, and the remote
    // SHA-256 re-read of a month. A slower link needs a larger StoragePolicy.operationTimeout.
    private val operations = new StorageOperations(policy)
    private val publisher = new ObjectPublisher(store, operations)

    /** Retrieves the selected months, then writes a receipt only if every month verified.
      * Steps: ensure bucket -> per month (check key, stream TLC into a pin-checked conditional create,
      *   re-read remote SHA-256, decode remotely) -> receipt.
      */
    def run(config: DirectConfig): DirectReport = {
        // The resolved target comes first, so a stale sbt server environment is visible before any write.
        log(s"Target ${StorageLayout.bucketUri(config.storage.bucket)} at ${config.storage.endpoint}, " +
            s"master ${config.master}, months ${config.months.map(_.value).mkString(",")}")
        operations.run(_ => store.ensureBucket())
        // LIMIT: trip files only. Reference files (dictionary and zones) stay with upload (M2.3).
        val items = config.months.map(month => retrieveMonth(config, month))
        // LIMIT: no transaction across months. A failed run leaves accepted months without a receipt.
        val verified = items.forall(_.result.success)
        val receipt = if (verified) Some(writeReceipt(config, items.flatMap(_.entry))) else None
        DirectReport(items.map(_.result), receipt)
    }

    /** Retrieves one month. The single catch point turning a month failure into a redacted result. */
    private def retrieveMonth(config: DirectConfig, month: Month): DirectItem = {
        Interrupts.check("Direct retrieval")
        val item = try {
            val entry = retrieveVerified(month)
            val message = s"${entry.action}, remote SHA-256 verified, ${entry.verification.rowCount} rows " +
                "fully decoded"
            DirectItem(ItemResult(month.value, success = true, message), Some(entry))
        } catch {
            case error if StorageFailures.denied(error) => throw new StorageAccessFailure
            case NonFatal(error) =>
                val message = config.redact(Option(error.getMessage).getOrElse(error.getClass.getSimpleName))
                DirectItem(ItemResult(month.value, success = false, message), None)
        }
        log(s"${month.value}: ${if (item.result.success) "OK" else "FAILED"} ${item.result.message}")
        item
    }

    /** Publishes a month unless its key exists, then requires the pinned decoding of the remote object.
      * `ObjectPublisher` checks the key before any GET and re-reads the remote SHA-256 against the pin.
      */
    private def retrieveVerified(month: Month): DirectEntry = {
        val pin = pins(month)
        val key = StorageLayout.rawTrip(month)
        val url = source(month)
        val download = new PinnedDownload(http, month, url, pin)
        // LIMIT: a run racing another writer can fail a month on the conditional-create precondition error.
        // The winner's object stays intact, and a rerun verifies and reuses it.
        val downloaded = publisher.publish(key, download.payload) == "uploaded"
        val verification = verifyRemote(month, key, pin)
        val action = if (downloaded) "downloaded" else "reused"
        // Transfer details come only from a GET this run observed, never from object timestamps.
        val transfer = download.transfer.filter(_ => downloaded)
        val verifiedAt = Instant.now.toString
        DirectEntry(key, pin.bytes, pin.sha256, action, verifiedAt, url, transfer, pin, verification)
    }

    /** Fully decodes the remote object and requires the pinned schemas and row count. */
    private def verifyRemote(month: Month, key: StorageKey, pin: TripPin): Verification = {
        val actual = RemoteVerifier.decode(verifier, operations, key)
        // LIMIT: an object committed but failing its remote SHA-256 re-read or this decoding stays under
        // nyc_raw/ without a receipt. It is never replaced automatically and must be inspected by hand.
        val name = StorageLayout.tripFilename(month)
        require(actual.shape == pin.shape, s"Remote Parquet schemas or row count differ from the pin: $name")
        actual
    }

    /** Writes the immutable receipt of a fully verified run and returns its key. */
    private def writeReceipt(config: DirectConfig, entries: Vector[DirectEntry]): StorageKey = {
        val completedAt = Instant.now()
        val id = StorageLayout.runId(completedAt)
        val receipt = DirectReceipt(
            config.storage.bucket,
            config.storage.endpoint,
            config.months,
            entries,
            id,
            completedAt,
            RuntimeVersions.current
        )
        val key = StorageLayout.directRun(id)
        publisher.publish(key, Payload.memory(DirectReceiptCodec.toJson(receipt)))
        log(s"Verified direct retrieval receipt: ${StorageLayout.uri(config.storage.bucket, key)}")
        key
    }
}

object DirectRunner {
    /** Runs with the production clients and always closes them: memory-buffered S3A uploads, Spark
      * decoding on the configured master, and the JDK HTTP client.
      */
    def run(config: DirectConfig): DirectReport =
        Using.resources(
            new S3aObjectStore(config.storage, memoryBuffered = true),
            new SparkRemoteVerifier(config.master, config.storage),
            new HttpDownload()
        )((store, verifier, http) => new DirectRunner(store, verifier, http).run(config))
}
