package nyctaxi.validation

import nyctaxi.contract.QualityFlags
import nyctaxi.validation.WorkingRow.{raise, source, DropoffZoneMatched, PickupZoneMatched}
import org.apache.spark.sql.{Column, DataFrame}
import org.apache.spark.sql.functions.{coalesce, col, lit}

/** Field block for pickup and drop-off zone keys (contract section "Codes and Zones").
  *
  * Input: the working row and the identifiers of the verified lookup.
  * Output: both keys as recorded, and one non-null boolean per key telling whether the lookup has it.
  *   A membership test replaces a join, so a row can never be multiplied.
  * Failure: none. An unmatched key keeps its value and raises a flag.
  */
object Zones {
    /** Checks each key on its own. A missing key is neither matched nor flagged. */
    def check(locationIds: Set[Int])(rows: DataFrame): DataFrame = {
        def matched(field: String): Column =
            coalesce(source(field).isInCollection(locationIds), lit(false))
        def unmatched(field: String, matched: String): FlagRule =
            FlagRule(QualityFlags.unrecognizedZone(field), col(field).isNotNull && !col(matched))
        rows
            .withColumn("PULocationID", source("PULocationID"))
            .withColumn("DOLocationID", source("DOLocationID"))
            .withColumn(PickupZoneMatched, matched("PULocationID"))
            .withColumn(DropoffZoneMatched, matched("DOLocationID"))
            .transform(raise(Seq(
                unmatched("PULocationID", PickupZoneMatched),
                unmatched("DOLocationID", DropoffZoneMatched)
            )))
    }
}
