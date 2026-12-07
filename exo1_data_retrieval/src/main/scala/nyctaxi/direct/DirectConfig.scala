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
    private val clusterMaster = "spark://[A-Za-z0-9](?:[A-Za-z0-9.-]*[A-Za-z0-9])?:([1-9][0-9]{0,4})".r

    /** True in a driver launched by spark-submit, which sets the deploy mode as a system property. */
    def launchedBySparkSubmit: Boolean = sys.props.contains("spark.submit.deployMode")

    /** Reads TAXI_MONTHS, SPARK_MASTER (default local[2]), and the S3 settings. RAW_DIR is ignored.
      * A standalone cluster master is accepted only in a driver launched by spark-submit.
      */
    def parse(values: Map[String, String], submitted: Boolean = launchedBySparkSubmit): DirectConfig = {
        val months = LocalSettings.months(values)
        val master = values.getOrElse("SPARK_MASTER", "local[2]")
        val cluster = master match {
            case clusterMaster(port) => port.toInt <= 65535
            case _ => false
        }
        require(
            master.matches(LocalSettings.localMaster) || cluster,
            "SPARK_MASTER must be local, local[N], local[*], or spark://host:port"
        )
        // LIMIT: from sbt or runMain, workers cannot reach the driver and lack this application and S3A,
        // so executors never register. Only spark-submit inside the Compose network provides both.
        require(
            !cluster || submitted,
            "SPARK_MASTER=spark://host:port requires spark-submit inside the Compose network"
        )
        DirectConfig(months, master, StorageSettings.parse(values))
    }
}
