package nyctaxi.validation

import nyctaxi.contract.Month
import org.apache.spark.sql.{Column, DataFrame}
import org.apache.spark.sql.functions._

/** One flag identifier and the condition that raises it. A NULL condition does not raise the flag. */
final case class FlagRule(flag: String, raised: Column)

/** Working columns that connect the blocks of the shared validation.
  *
  * Input: a raw month whose schema was checked.
  * Output: the untouched source row as one struct, `source_month`, and a growing array of raised flags.
  *   Field blocks read the struct and add published columns next to it, so `Airport_fee` and `airport_fee`
  *   never compete under Spark's case-insensitive column resolution.
  * Failure: none.
  */
private[validation] object WorkingRow {
    val Source = "source"
    val RaisedFlags = "raised_flags"
    val PickupZoneMatched = "pickup_zone_matched"
    val DropoffZoneMatched = "dropoff_zone_matched"
    val Accepted = "accepted"

    /** First block: sets the source row aside before any field is checked. */
    def open(month: Month)(raw: DataFrame): DataFrame = raw.select(
        struct(col("*")).as(Source),
        lit(month.value).as("source_month"),
        array().cast("array<string>").as(RaisedFlags)
    )

    /** A source value, addressed by its source spelling. */
    def source(field: String): Column = col(s"$Source.$field")

    /** Appends the flags whose condition holds, in any order. `RowDecision` sorts the complete array. */
    def raise(rules: Seq[FlagRule])(rows: DataFrame): DataFrame = {
        val raised = array_compact(array(rules.map(rule => when(rule.raised, lit(rule.flag))): _*))
        rows.withColumn(RaisedFlags, concat(col(RaisedFlags), raised))
    }
}
