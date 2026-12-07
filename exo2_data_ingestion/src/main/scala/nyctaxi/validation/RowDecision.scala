package nyctaxi.validation

import nyctaxi.contract.{PublishedRow, QualityFlags}
import nyctaxi.validation.WorkingRow._
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

/** Last block: accepts or rejects each row once (contract section "Row Outcome").
  *
  * Input: the working row after every field block.
  * Output: the source struct, the 24 published columns, both zone matches, and the decision.
  *   `quality_flags` is sorted and distinct. On a rejected row it also holds `no_usable_trip_information`,
  *   so the same array gives the rejection reasons.
  * Failure: a missing field block fails the analysis of the plan, before any row is read.
  */
object RowDecision {
    /** Nullable published fields that show a trip on their own. Zone keys qualify only when matched. */
    private val qualifying = Vector(
        "tpep_pickup_datetime",
        "tpep_dropoff_datetime",
        "trip_distance",
        "passenger_count"
    ) ++ PublishedRow.amounts

    /** Accepts a row holding at least one usable value, whatever its flags. */
    def decide(rows: DataFrame): DataFrame = {
        val usable = qualifying.map(col(_).isNotNull) ++ Seq(col(PickupZoneMatched), col(DropoffZoneMatched))
        val flags = array_compact(sort_array(array_distinct(col(RaisedFlags))))
        val columns = Source +: PublishedRow.schema.fieldNames.toSeq :++
            Seq(PickupZoneMatched, DropoffZoneMatched, Accepted)
        rows
            .withColumn(Accepted, usable.reduce(_ || _))
            .transform(raise(Seq(FlagRule(QualityFlags.NoUsableTripInformation, !col(Accepted)))))
            .withColumn("quality_flags", flags)
            .select(columns.map(col): _*)
    }
}
