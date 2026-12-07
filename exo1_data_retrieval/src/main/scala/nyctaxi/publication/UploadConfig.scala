package nyctaxi.publication

import java.net.URI
import java.nio.file.{Path, Paths}
import nyctaxi.contract.Month
import nyctaxi.shared.{LocalSettings, StorageSettings}

/** Validated upload settings for RustFS publication (interfaces I3 and I11, task M2.3).
  *
  * Input: positional overrides, the process environment as a map, and the repository root.
  * Output: months, RAW_DIR, local Spark master, S3 endpoint, credentials, and bucket.
  * Failure: `IllegalArgumentException` before any storage access. Credentials never appear in `toString`.
  */
final case class UploadConfig(
    months: Vector[Month],
    rawDir: Path,
    root: Path,
    master: String,
    endpoint: URI,
    accessKey: String,
    secretKey: String,
    bucket: String
) {
    override def toString: String = s"UploadConfig($months,$rawDir,$master,$endpoint,$bucket)"

    /** The storage part of this configuration, as the shared object store and verifier expect it. */
    def storage: StorageSettings = StorageSettings(endpoint, accessKey, secretKey, bucket)

    /** Removes both credentials from a message before it is printed or logged. */
    def redact(message: String): String = storage.redact(message)
}

object UploadConfig {
    /** Both launch paths share the month, RAW_DIR, and master validation of retrieve. */
    def parse(
        args: Array[String],
        env: Map[String, String],
        positional: Boolean = false,
        root: Path = Paths.get(sys.props.getOrElse("nyctaxi.repositoryRoot", ""))
    ): UploadConfig = {
        require(
            if (positional) args.length <= 2 && !args.exists(_.startsWith("--")) else args.isEmpty,
            "Use upload [months] [rawDir], standalone --help, or the environment-based runMain entry point"
        )
        val overrides = Vector("TAXI_MONTHS", "RAW_DIR").zip(args).toMap
        val values = Map("SPARK_MASTER" -> "local[2]") ++ env ++ overrides
        val local = LocalSettings.parse(values, root)
        val storage = StorageSettings.parse(values)
        UploadConfig(
            local.months,
            local.rawDir,
            root.toAbsolutePath.normalize(),
            local.master,
            storage.endpoint,
            storage.accessKey,
            storage.secretKey,
            storage.bucket
        )
    }
}
