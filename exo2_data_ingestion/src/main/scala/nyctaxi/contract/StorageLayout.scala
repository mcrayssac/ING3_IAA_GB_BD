package nyctaxi.contract

/** Object key below the lake root, never a full URI. A key ending with `/` is a partition prefix. */
final case class StorageKey(value: String) {
    require(
        value.nonEmpty && !value.startsWith("/") && !value.contains("://"),
        s"Invalid storage key: $value"
    )
    override def toString: String = value
}

/** Locations read and written by the ingestion job (interfaces I4, I5, and I11).
  *
  * Input: months and the root URI of the lake, `s3a://<bucket>` in production or `file://` in tests.
  * Output: object keys, partition prefixes, and full URIs.
  * Failure: an invalid key throws `IllegalArgumentException` through `StorageKey`.
  */
object StorageLayout {
    /** Unchanged trip file published by exo1. Its filename is the origin of `source_month`. */
    def rawTrip(month: Month): StorageKey =
        StorageKey(s"nyc_raw/yellow_tripdata_${month.value}.parquet")

    /** Zone lookup of the reference snapshot fixed by the cleaned data contract. */
    val zoneLookup: StorageKey =
        StorageKey(s"nyc_reference/tlc/${CleanedContract.LookupSnapshotId}/taxi_zone_lookup.csv")

    /** Quarantine partition holding the rejected rows of one month. */
    def quarantine(month: Month): StorageKey =
        StorageKey(s"nyc_quarantine/yellow_tripdata/source_month=${month.value}/")

    /** Working directory of one month while its quarantine is prepared, outside the quarantine dataset. */
    def quarantineStaging(month: Month): StorageKey =
        StorageKey(s"nyc_quarantine/_staging_${month.value}/")

    /** Cleaned partition holding the accepted rows of one month. */
    def cleaned(month: Month): StorageKey =
        StorageKey(s"nyc_cleaned/yellow_tripdata/source_month=${month.value}/")

    /** Working directory of one month while its cleaned rows are prepared, outside the cleaned dataset. */
    def cleanedStaging(month: Month): StorageKey =
        StorageKey(s"nyc_cleaned/_staging_${month.value}/")

    /** Validation summary of one month, addressed by contract version. */
    def validationSummary(month: Month): StorageKey = StorageKey(
        s"nyc_metadata/tlc/validation/v${CleanedContract.Version}/source_month=${month.value}/summary.json"
    )

    /** Publication receipt of one cleaned month, addressed by contract version. */
    def publicationReceipt(month: Month): StorageKey = StorageKey(
        s"nyc_metadata/tlc/cleaned/v${CleanedContract.Version}/source_month=${month.value}/publication.json"
    )

    /** Lake root of a bucket, as Hadoop and Spark address it. */
    def bucketRoot(bucket: String): String = s"s3a://$bucket"

    /** Full URI of a key below the lake root. */
    def uri(root: String, key: StorageKey): String = s"${root.stripSuffix("/")}/${key.value}"
}
