package nyctaxi.validation

import nyctaxi.contract.Month
import org.apache.spark.sql.DataFrame

/** Shared validation of one source month against the cleaned data contract, version 1 (task M3.2).
  *
  * Input: the raw month exactly as Spark reads it, and the identifiers of the verified zone lookup.
  * Output: an `AdjudicatedMonth`, lazily evaluated. No row is added, removed, or deduplicated.
  * Failure: an unexpected schema throws `BlockedMonthException` before any row is read.
  */
object MonthValidation {
    /** Adjudicates every row of a month once.
      * Steps: check the schema -> set the source row aside -> check each field family -> decide each row.
      */
    def adjudicate(raw: DataFrame, month: Month, locationIds: Set[Int]): AdjudicatedMonth = {
        val variant = SchemaCheck.variantOf(month, raw.schema)
        // Add, remove, or reorder field blocks here only. Each block has its own spec.
        val rows = raw
            .transform(WorkingRow.open(month))
            .transform(Codes.check(variant))
            .transform(TripTime.check(month))
            .transform(Measures.check)
            .transform(Zones.check(locationIds))
            .transform(Money.check)
            .transform(RowDecision.decide)
        AdjudicatedMonth(month, variant, rows)
    }
}
