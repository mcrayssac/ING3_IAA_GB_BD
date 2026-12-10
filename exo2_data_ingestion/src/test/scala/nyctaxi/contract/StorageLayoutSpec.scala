package nyctaxi.contract

import org.scalatest.funsuite.AnyFunSuite

/** Keys are published contracts, so every layout is pinned here. */
class StorageLayoutSpec extends AnyFunSuite {
    private val may = Month("2026-05")

    test("raw, lookup, quarantine, and summary keys follow interfaces I4, I5, and I11") {
        assert(StorageLayout.rawTrip(may).value == "nyc_raw/yellow_tripdata_2026-05.parquet")
        assert(StorageLayout.zoneLookup.value == "nyc_reference/tlc/20260919T204934Z/taxi_zone_lookup.csv")
        assert(StorageLayout.quarantine(may).value == "nyc_quarantine/yellow_tripdata/source_month=2026-05/")
        assert(StorageLayout.quarantineStaging(may).value == "nyc_quarantine/_staging_2026-05/")
        assert(StorageLayout.validationSummary(may).value ==
            "nyc_metadata/tlc/validation/v1/source_month=2026-05/summary.json")
    }

    test("cleaned partitions, their staging, and their receipts follow interface I5") {
        assert(StorageLayout.cleaned(may).value == "nyc_cleaned/yellow_tripdata/source_month=2026-05/")
        assert(StorageLayout.cleanedStaging(may).value == "nyc_cleaned/_staging_2026-05/")
        assert(StorageLayout.publicationReceipt(may).value ==
            "nyc_metadata/tlc/cleaned/v1/source_month=2026-05/publication.json")
    }

    test("the same key resolves below a bucket and below a local directory") {
        val key = StorageKey("nyc_raw/a")
        assert(StorageLayout.uri(StorageLayout.bucketRoot("nyc-taxi"), key) == "s3a://nyc-taxi/nyc_raw/a")
        assert(StorageLayout.uri("file:///tmp/lake/", key) == "file:///tmp/lake/nyc_raw/a")
    }

    test("invalid months and keys are rejected at construction") {
        for (text <- Vector("2026-5", "2026-13", "26-05", ""))
            intercept[IllegalArgumentException](Month(text))
        for (text <- Vector("", "/nyc_raw/a", "s3a://nyc-taxi/a"))
            intercept[IllegalArgumentException](StorageKey(text))
    }
}
