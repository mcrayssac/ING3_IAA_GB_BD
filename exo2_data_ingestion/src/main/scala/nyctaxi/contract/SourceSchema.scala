package nyctaxi.contract

import org.apache.spark.sql.types._

/** One reviewed source schema and the months whose file must have it. */
final case class SchemaVariant(name: String, months: Set[Month], schema: StructType) {
    /** Variant A has no `request_source` column, which differs from a NULL in an existing column. */
    def hasRequestSource: Boolean = schema.fieldNames.contains("request_source")
}

/** Source schemas accepted by version 1 of the cleaned data contract (interface I4).
  *
  * Input: none.
  * Output: the variants, with exact source names and Spark logical types.
  * Failure: none. `SchemaCheck` compares a file with these variants.
  */
object SourceSchema {
    private val common = new StructType()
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
        .add("fare_amount", DoubleType)
        .add("extra", DoubleType)
        .add("mta_tax", DoubleType)
        .add("tip_amount", DoubleType)
        .add("tolls_amount", DoubleType)
        .add("improvement_surcharge", DoubleType)
        .add("total_amount", DoubleType)
        .add("congestion_surcharge", DoubleType)
        .add("Airport_fee", DoubleType)
        .add("cbd_congestion_fee", DoubleType)

    val A: SchemaVariant = SchemaVariant("A", Set(Month("2026-05")), common)
    val B: SchemaVariant =
        SchemaVariant("B", Set("2026-06", "2026-07").map(Month(_)), common.add("request_source", StringType))

    /** A reviewed variant is added here and in the contract table, nowhere else. */
    val variants: Vector[SchemaVariant] = Vector(A, B)
}
