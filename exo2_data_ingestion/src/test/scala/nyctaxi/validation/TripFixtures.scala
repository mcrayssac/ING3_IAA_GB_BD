package nyctaxi.validation

import java.time.{LocalDateTime, YearMonth}
import nyctaxi.contract.{Month, SchemaVariant, SourceSchema}
import nyctaxi.shared.LocalSpark
import org.apache.spark.sql.{DataFrame, Row}
import org.scalatest.Suite

/** Tiny generated source rows. A row is a map of source values, so a test names only what it is about. */
trait TripFixtures extends LocalSpark { this: Suite =>
    protected type SourceRow = Map[String, Any]
    protected val may: Month = Month("2026-05")
    protected val june: Month = Month("2026-06")

    /** Small stand-in for the official lookup. 999 is the unmatched key used by the contract examples. */
    protected val locationIds: Set[Int] = Set(91, 132, 170, 233, 264, 265)

    protected def at(text: String): LocalDateTime = LocalDateTime.parse(text)

    /** A complete trip that raises no flag in the given month. */
    protected def ordinary(month: Month): SourceRow = {
        val pickup = YearMonth.parse(month.value).atDay(10).atTime(10, 0)
        Map(
            "VendorID" -> 2,
            "tpep_pickup_datetime" -> pickup,
            "tpep_dropoff_datetime" -> pickup.plusMinutes(15),
            "passenger_count" -> 1L,
            "trip_distance" -> 2.5,
            "RatecodeID" -> 1L,
            "store_and_fwd_flag" -> "N",
            "PULocationID" -> 132,
            "DOLocationID" -> 170,
            "payment_type" -> 1L,
            "fare_amount" -> 14.2,
            "extra" -> 1.0,
            "mta_tax" -> 0.5,
            "tip_amount" -> 3.94,
            "tolls_amount" -> 0.0,
            "improvement_surcharge" -> 1.0,
            "total_amount" -> 23.89,
            "congestion_surcharge" -> 2.5,
            "Airport_fee" -> 0.0,
            "cbd_congestion_fee" -> 0.75,
            "request_source" -> "A"
        )
    }

    /** An ordinary row with some values replaced. */
    protected def trip(changes: (String, Any)*): SourceRow = ordinary(june) ++ changes

    /** A row whose fields are all NULL except the given ones. */
    protected def only(values: (String, Any)*): SourceRow = values.toMap

    /** Builds a raw month. An RDD source keeps Spark from evaluating the blocks on the driver at planning. */
    protected def raw(rows: Seq[SourceRow], variant: SchemaVariant = SourceSchema.B): DataFrame = {
        val values = rows.map(row => Row.fromSeq(variant.schema.fieldNames.toSeq.map(row.getOrElse(_, null))))
        spark.createDataFrame(spark.sparkContext.parallelize(values, 2), variant.schema)
    }

    protected def adjudicate(rows: SourceRow*): AdjudicatedMonth =
        MonthValidation.adjudicate(raw(rows), june, locationIds)

    /** Runs one field block alone. Returns the given columns and the raised flags of each row, in order. */
    protected def runBlock(block: DataFrame => DataFrame, fields: String*)(rows: SourceRow*)
        : Seq[(Seq[Any], Set[String])] =
        raw(rows).transform(WorkingRow.open(june)).transform(block).collect().toSeq.map { row =>
            fields.map(row.getAs[Any](_)) ->
                row.getAs[scala.collection.Seq[String]](WorkingRow.RaisedFlags).toSet
        }
}
