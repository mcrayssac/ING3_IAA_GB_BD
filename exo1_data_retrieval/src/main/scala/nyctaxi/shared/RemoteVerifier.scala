package nyctaxi.shared

import nyctaxi.contract.{StorageKey, StorageLayout}
import org.apache.hadoop.fs.{Path => HadoopPath}

/** Full Spark decoding of a published Parquet object (interface I3, task M2.3).
  *
  * Input: the key of an object already accepted by SHA-256 in the configured bucket.
  * Output: the observed schemas and row count, compared with the expected decoding by the caller.
  * Failure: unreadable or corrupt remote data throws. `close` stops the Spark session and may cancel a read.
  */
trait RemoteVerifier extends AutoCloseable {
    def verify(key: StorageKey): Verification
    override def close(): Unit = ()
}

object RemoteVerifier {
    /** Decodes one object within the storage deadline and retries, stopping Spark when it expires. */
    def decode(verifier: RemoteVerifier, operations: StorageOperations, key: StorageKey): Verification =
        operations.run { scope =>
            scope.onCancel(() => verifier.close())
            val verified = verifier.verify(key)
            scope.check()
            verified
        }
}

/** Reads objects through S3A with the same settings as the object store, on the given Spark master. */
final class SparkRemoteVerifier(
    master: String,
    config: StorageSettings,
    policy: StoragePolicy = StoragePolicy()
) extends RemoteVerifier {
    private val verifier = new SparkParquetVerifier(master, S3aObjectStore.settings(config, policy))

    override def verify(key: StorageKey): Verification =
        verifier.verify(new HadoopPath(StorageLayout.uri(config.bucket, key)))

    override def close(): Unit = verifier.close()
}
