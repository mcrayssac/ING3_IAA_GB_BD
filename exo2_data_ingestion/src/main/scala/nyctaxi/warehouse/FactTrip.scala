package nyctaxi.warehouse

import java.time.LocalDate
import nyctaxi.contract.{PublishedRow, QualityFlags}
import org.apache.spark.sql.{Column, DataFrame}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._

/** Rows of `dw.fact_trip` built from the accepted rows of one month (interface I7, task M4.3).
  *
  * Input: the accepted view of an adjudicated month, with the 24 published columns of contract version 1, and
  *   the dates that `dw.dim_date` holds.
  * Output: the 32 columns of `dw.fact_trip` other than `trip_id`, in table order, with lowercase names and
  *   the types of the logical schema. No row is added, removed, or merged, and no key is converted.
  * Failure: input columns that drift from the published row fail the analysis of the plan.
  */
object FactTrip {
    /** Version of the cleaned data contract whose published row this mapping implements. */
    val ContractVersion = 1

    /** Refuses another contract version, which requires a review of the dimensional model first. */
    def requireContract(version: Int): Unit = require(
        version == ContractVersion,
        s"The warehouse loads cleaned data contract version $ContractVersion only, not version $version"
    )

    /** Each pair of the join policy: published field, key column, and the flag that diverts its value to the
      * `_unrecognized` column.
      */
    private val pairs: Vector[(String, String, String)] = Vector(
        ("VendorID", "vendor_id", QualityFlags.unrecognizedCode("VendorID")),
        ("RatecodeID", "ratecode_id", QualityFlags.unrecognizedCode("RatecodeID")),
        ("store_and_fwd_flag", "store_and_fwd_flag", QualityFlags.unrecognizedCode("store_and_fwd_flag")),
        ("PULocationID", "pu_location_id", QualityFlags.unrecognizedZone("PULocationID")),
        ("DOLocationID", "do_location_id", QualityFlags.unrecognizedZone("DOLocationID")),
        ("payment_type", "payment_type", QualityFlags.unrecognizedCode("payment_type"))
    )

    /** Columns of `dw.fact_trip` in table order, without `trip_id`, which PostgreSQL generates. */
    val schema: StructType = {
        val trip = new StructType()
            .add("vendor_id", IntegerType)
            .add("vendor_id_unrecognized", IntegerType)
            .add("tpep_pickup_datetime", TimestampNTZType)
            .add("pickup_date_key", IntegerType)
            .add("pickup_hour", ShortType)
            .add("tpep_dropoff_datetime", TimestampNTZType)
            .add("passenger_count", LongType)
            .add("trip_distance", DoubleType)
            .add("ratecode_id", LongType)
            .add("ratecode_id_unrecognized", LongType)
            .add("store_and_fwd_flag", StringType)
            .add("store_and_fwd_flag_unrecognized", StringType)
            .add("pu_location_id", IntegerType)
            .add("pu_location_id_unrecognized", IntegerType)
            .add("do_location_id", IntegerType)
            .add("do_location_id_unrecognized", IntegerType)
            .add("payment_type", LongType)
            .add("payment_type_unrecognized", LongType)
        PublishedRow.amounts.foldLeft(trip)(_.add(_, PublishedRow.amountType))
            .add("request_source", StringType)
            .add("trip_duration_seconds", DoubleType)
            .add("quality_flags", ArrayType(StringType, containsNull = false), nullable = false)
            .add("source_month", StringType, nullable = false)
    }

    /** Maps accepted rows to fact rows. The date and the hour come from the pickup wall clock.
      * Spark reads the date and the hour of a `TimestampNTZType` value without any time zone, so the result
      * depends on neither the session nor the JVM time zone.
      */
    def from(accepted: DataFrame, calendar: Set[LocalDate]): DataFrame = {
        val pickup = col("tpep_pickup_datetime")
        val day = to_date(pickup)
        val dateKey = year(day) * 10000 + month(day) * 100 + dayofmonth(day)
        val inCalendar = day.isin(calendar.toVector.sortBy(_.toEpochDay): _*)
        val pairColumns = pairs.flatMap { case (field, column, flag) =>
            val diverted = array_contains(col("quality_flags"), flag)
            Vector(
                column -> when(!diverted, col(field)),
                s"${column}_unrecognized" -> when(diverted, col(field))
            )
        }
        val derived: Map[String, Column] = pairColumns.toMap ++ Map(
            "pickup_date_key" -> when(inCalendar, dateKey),
            "pickup_hour" -> hour(pickup).cast(ShortType)
        )
        accepted
            .select(schema.fieldNames.toSeq.map(name => derived.getOrElse(name, col(name)).as(name)): _*)
            .to(schema)
    }
}
