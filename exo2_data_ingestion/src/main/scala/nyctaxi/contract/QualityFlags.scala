package nyctaxi.contract

/** Stable flag identifiers of the cleaned data contract, version 1 (interface I5).
  *
  * Input: published field names.
  * Output: the identifiers, and the complete list in the order of the contract table.
  * Failure: none.
  */
object QualityFlags {
    def nonfinite(field: String): String = s"nonfinite:$field"
    def subcent(field: String): String = s"subcent:$field"
    def outOfRange(field: String): String = s"out_of_range:$field"
    def negative(field: String): String = s"negative:$field"
    def unrecognizedCode(field: String): String = s"unrecognized_code:$field"
    def unrecognizedZone(field: String): String = s"unrecognized_zone:$field"
    def ambiguousLocalTime(field: String): String = s"ambiguous_local_time:$field"
    def nonexistentLocalTime(field: String): String = s"nonexistent_local_time:$field"
    val DropoffBeforePickup = "dropoff_before_pickup"
    val PickupOutsideSourceMonth = "pickup_outside_source_month"
    val DistanceAboveReviewMarker = "above_review_marker:trip_distance"

    /** Raised on rejected rows only, so its count equals the number of rejected rows. */
    val NoUsableTripInformation = "no_usable_trip_information"

    /** Every identifier a version 1 summary lists, including those that no row carries. */
    val all: Vector[String] = {
        val endpoints = Vector("tpep_pickup_datetime", "tpep_dropoff_datetime")
        (PublishedRow.amounts :+ "trip_distance").map(nonfinite) ++
            PublishedRow.amounts.map(subcent) ++
            PublishedRow.amounts.map(outOfRange) ++
            Vector("trip_distance", "passenger_count").map(negative) ++
            Vector("VendorID", "RatecodeID", "payment_type", "store_and_fwd_flag").map(unrecognizedCode) ++
            Vector("PULocationID", "DOLocationID").map(unrecognizedZone) ++
            Vector(DropoffBeforePickup) ++
            endpoints.map(ambiguousLocalTime) ++
            endpoints.map(nonexistentLocalTime) ++
            Vector(PickupOutsideSourceMonth, DistanceAboveReviewMarker, NoUsableTripInformation)
    }
}
