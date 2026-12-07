package nyctaxi.contract

import org.scalatest.funsuite.AnyFunSuite

/** Flag identifiers are stable, so the complete list is compared with literal text. */
class QualityFlagsSpec extends AnyFunSuite {
    private val amounts = "fare_amount extra mta_tax tip_amount tolls_amount improvement_surcharge " +
        "total_amount congestion_surcharge airport_fee cbd_congestion_fee"

    private def identifiers(prefix: String, fields: String): Vector[String] =
        fields.split(" ").toVector.map(field => s"$prefix:$field")

    test("the 47 identifiers match the quality flags table of the contract") {
        val endpoints = "tpep_pickup_datetime tpep_dropoff_datetime"
        val expected = identifiers("nonfinite", s"$amounts trip_distance") ++
            identifiers("subcent", amounts) ++
            identifiers("out_of_range", amounts) ++
            identifiers("negative", "trip_distance passenger_count") ++
            identifiers("unrecognized_code", "VendorID RatecodeID payment_type store_and_fwd_flag") ++
            identifiers("unrecognized_zone", "PULocationID DOLocationID") ++
            Vector("dropoff_before_pickup") ++
            identifiers("ambiguous_local_time", endpoints) ++
            identifiers("nonexistent_local_time", endpoints) ++
            Vector(
                "pickup_outside_source_month",
                "above_review_marker:trip_distance",
                "no_usable_trip_information"
            )
        assert(QualityFlags.all == expected)
        assert(expected.size == 47 && expected.distinct == expected)
    }
}
