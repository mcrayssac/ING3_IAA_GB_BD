package nyctaxi.validation

import nyctaxi.contract.{Month, PublishedRow, QualityFlags, SchemaVariant}
import nyctaxi.validation.WorkingRow.{Accepted, DropoffZoneMatched, PickupZoneMatched}
import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.functions._

/** Every row read is either accepted or rejected, never both and never neither. */
final case class RowCounts(read: Long, accepted: Long, rejected: Long) {
    require(read == accepted + rejected, s"Read $read rows, accepted $accepted, and rejected $rejected")
}

/** Usable values among the accepted rows that share one exact `payment_type`, NULL included.
  * `nonNull` counts the present values of each published field. `matchedZones` counts the keys found in the
  * lookup, because a present key is not always a known zone.
  */
final case class PaymentTypeCoverage(
    paymentType: Option[Long],
    rows: Long,
    nonNull: Vector[(String, Long)],
    matchedZones: Vector[(String, Long)]
)

/** Validation summary of one month (contract section "Row Outcome", task M3.2).
  *
  * Input: an adjudicated month. Nothing is counted from the raw file, and no rule is evaluated again.
  * Output: row counts, the number of rows carrying each flag, and integer coverage by `payment_type`.
  * Failure: counts that contradict each other, or an unknown flag, throw `IllegalArgumentException`.
  */
final case class MonthSummary(
    month: Month,
    variant: SchemaVariant,
    rows: RowCounts,
    flags: Vector[(String, Long)],
    coverage: Vector[PaymentTypeCoverage]
) {
    require(
        flags.toMap.get(QualityFlags.NoUsableTripInformation).contains(rows.rejected),
        "Unexplained rejection"
    )
    require(coverage.map(_.rows).sum == rows.accepted, "Coverage does not add up to the accepted rows")
}

object MonthSummary {
    private val zones = Vector("PULocationID" -> PickupZoneMatched, "DOLocationID" -> DropoffZoneMatched)

    /** Counts an adjudicated month with two aggregations. Call it inside `AdjudicatedMonth.persisted`. */
    def of(month: AdjudicatedMonth): MonthSummary = {
        val groups = countGroups(month.rows)
        val (accepted, rejected) = groups.partition { case (isAccepted, _) => isAccepted }
        val rows = RowCounts(total(groups), total(accepted), total(rejected))
        MonthSummary(month.month, month.variant, rows, countFlags(month.rows), accepted.map(_._2))
    }

    private def total(groups: Vector[(Boolean, PaymentTypeCoverage)]): Long = groups.map(_._2.rows).sum

    /** Counts rows, present values, and matched zones by decision and payment type, NULL type last. */
    private def countGroups(rows: DataFrame): Vector[(Boolean, PaymentTypeCoverage)] = {
        val fields = PublishedRow.schema.fieldNames.toSeq
        val counts = fields.map(field => count(col(field))) ++ zones.map { case (_, matched) =>
            count_if(col(matched))
        }
        // LIMIT: one group per distinct payment_type reaches the driver. A corrupt column with millions of
        // distinct codes would make the summary as large.
        rows.groupBy(col(Accepted), col("payment_type")).agg(count(lit(1)), counts: _*)
            .orderBy(col(Accepted), col("payment_type").asc_nulls_last)
            .collect().toVector.map(row => row.getBoolean(0) -> coverage(row, fields))
    }

    /** Reads one aggregated row: decision, payment type, row count, then one count per field and per zone. */
    private def coverage(row: Row, fields: Seq[String]): PaymentTypeCoverage = {
        val counts = (3 until row.length).map(row.getLong)
        PaymentTypeCoverage(
            if (row.isNullAt(1)) None else Some(row.getLong(1)),
            row.getLong(2),
            fields.zip(counts).toVector,
            zones.map(_._1).zip(counts.drop(fields.size))
        )
    }

    /** Counts the rows carrying each flag, rejected rows included, and lists the absent flags at zero. */
    private def countFlags(rows: DataFrame): Vector[(String, Long)] = {
        val counts = rows.select(explode(col("quality_flags")).as("flag")).groupBy("flag").count()
            .collect().map(row => row.getString(0) -> row.getLong(1)).toMap
        val unknown = counts.keySet -- QualityFlags.all
        require(unknown.isEmpty, s"Flags outside the contract: ${unknown.mkString(", ")}")
        QualityFlags.all.map(flag => flag -> counts.getOrElse(flag, 0L))
    }
}
