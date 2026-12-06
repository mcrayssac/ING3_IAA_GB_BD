package nyctaxi.direct

import nyctaxi.contract.Month
import nyctaxi.shared.{LocalSettings, StorageSettings}

/** Validated settings of the direct TLC to RustFS retrieval (interfaces I1 and I3, task M2.4).
  *
  * Input: the process environment as a map, with any command-line months already merged into TAXI_MONTHS.
  * Output: months, a local or standalone cluster Spark master, and the S3 endpoint, credentials, and bucket.
  * Failure: `IllegalArgumentException` naming the invalid setting, before any network access.
  *   Credentials never appear in `toString` or in validation messages.
  */
final case class DirectConfig(months: Vector[Month], master: String, storage: StorageSettings) {
    /** Removes both credentials from a message before it is printed or logged. */
    def redact(message: String): String = storage.redact(message)
}

object DirectConfig {
    private val clusterMaster = "spark://[A-Za-z0-9](?:[A-Za-z0-9.-]*[A-Za-z0-9])?:[1-9][0-9]{0,4}"

    /** Reads TAXI_MONTHS, SPARK_MASTER (default local[2]), and the S3 settings. RAW_DIR is ignored. */
    def parse(values: Map[String, String]): DirectConfig = {
        val months = LocalSettings.months(values)
        val master = values.getOrElse("SPARK_MASTER", "local[2]")
        require(
            master.matches(LocalSettings.localMaster) || master.matches(clusterMaster),
            "SPARK_MASTER must be local, local[N], local[*], or spark://host:port"
        )
        DirectConfig(months, master, StorageSettings.parse(values))
    }
}
