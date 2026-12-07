package nyctaxi.contract

import org.apache.spark.sql.types._

/** The 24 columns of an accepted row, version 1 (interface I5).
  *
  * Input: none.
  * Output: the published schema in contract order, and the groups of fields that share a rule.
  * Failure: none.
  */
object PublishedRow {
    /** Ten signed dollar amounts, in published order. */
    val amounts: Vector[String] = Vector(
        "fare_amount",
        "extra",
        "mta_tax",
        "tip_amount",
        "tolls_amount",
        "improvement_surcharge",
        "total_amount",
        "congestion_surcharge",
        "airport_fee",
        "cbd_congestion_fee"
    )
    val amountType: DecimalType = DecimalType(12, 2)

    private val trip = new StructType()
        .add("VendorID", IntegerType)
        .add("tpep_pickup_datetime", TimestampNTZType)
        .add("tpep_dropoff_datetime", TimestampNTZType)
        .add("passenger_count", LongType)
        .add("trip_distance", DoubleType)
        .add("RatecodeID", LongType)
        .add("store_and_fwd_flag", StringType)
        .add("PULocationID", IntegerType)
        .add("DOLocationID", IntegerType)
        .add("payment_type", LongType)

    val schema: StructType = amounts.foldLeft(trip)(_.add(_, amountType))
        .add("request_source", StringType)
        .add("trip_duration_seconds", DoubleType)
        .add("quality_flags", ArrayType(StringType, containsNull = false), nullable = false)
        .add("source_month", StringType, nullable = false)

    /** Source spelling of a published field. `Airport_fee` is the only renamed one. */
    def sourceName(field: String): String = if (field == "airport_fee") "Airport_fee" else field
}
