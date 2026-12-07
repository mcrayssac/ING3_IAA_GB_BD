package nyctaxi.validation

import nyctaxi.contract.Month
import nyctaxi.shared.StorageSettings

/** Validated settings of the shared validation command (interfaces I4 and I5, task M3.2).
  *
  * Input: the process environment as a map, with any command-line months already merged into TAXI_MONTHS.
  * Output: months, a local or standalone cluster Spark master, and the S3 endpoint, credentials, and bucket.
  * Failure: `IllegalArgumentException` naming the invalid setting, before any storage access.
  *   Credentials never appear in `toString` or in validation messages.
  */
final case class ValidationConfig(months: Vector[Month], master: String, storage: StorageSettings)

object ValidationConfig {
    private val localMaster = "local(?:\\[(?:\\*|[1-9][0-9]*)\\])?"
    private val clusterMaster = "spark://[A-Za-z0-9](?:[A-Za-z0-9.-]*[A-Za-z0-9])?:[1-9][0-9]{0,4}"

    /** Reads TAXI_MONTHS (default all three), SPARK_MASTER (default local[2]), and the S3 settings. */
    def parse(values: Map[String, String]): ValidationConfig = {
        val master = values.getOrElse("SPARK_MASTER", "local[2]")
        require(
            master.matches(localMaster) || master.matches(clusterMaster),
            "SPARK_MASTER must be local, local[N], local[*], or spark://host:port"
        )
        ValidationConfig(months(values), master, StorageSettings.parse(values))
    }

    /** A distinct comma-separated subset of the months covered by the cleaned data contract. */
    private def months(values: Map[String, String]): Vector[Month] = {
        val allowed = Month.selected.map(_.value)
        val months =
            values.getOrElse("TAXI_MONTHS", allowed.mkString(",")).split(",", -1).toVector.map(_.trim)
        require(
            months.forall(allowed.contains),
            "TAXI_MONTHS must select 2026-05, 2026-06, or 2026-07 using comma-separated YYYY-MM values"
        )
        require(months.distinct == months, "TAXI_MONTHS must not contain duplicates")
        months.map(Month(_))
    }
}
