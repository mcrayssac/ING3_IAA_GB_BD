package nyctaxi.validation

import nyctaxi.contract.QualityFlags
import nyctaxi.validation.WorkingRow.{raise, source}
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions.{col, when}

/** Field block for `trip_distance` and `passenger_count` (contract section "Distance and Passenger Count").
  *
  * Input: the working row.
  * Output: both measurements, NULL when they cannot be a measurement. Zeros and large values are kept.
  * Failure: none.
  */
object Measures {
    // LIMIT: the marker comes from profiling three months, not from TLC. A wrong distance below it carries no
    // flag, and moving it requires a new contract version.
    private val reviewMarkerMiles = 1000.0

    /** Nulls impossible measurements. The review marker reads the published distance, so a nulled infinite
      * distance does not receive it.
      */
    def check(rows: DataFrame): DataFrame = {
        val distance = source("trip_distance")
        val passengers = source("passenger_count")
        val nonfinite = distance.isNaN || distance.isin(Double.PositiveInfinity, Double.NegativeInfinity)
        val negative = !nonfinite && distance < 0
        rows
            .withColumn("trip_distance", when(!nonfinite && distance >= 0, distance))
            .withColumn("passenger_count", when(passengers >= 0, passengers))
            .transform(raise(Seq(
                FlagRule(QualityFlags.nonfinite("trip_distance"), nonfinite),
                FlagRule(QualityFlags.negative("trip_distance"), negative),
                FlagRule(QualityFlags.negative("passenger_count"), passengers < 0),
                FlagRule(QualityFlags.DistanceAboveReviewMarker, col("trip_distance") > reviewMarkerMiles)
            )))
    }
}
