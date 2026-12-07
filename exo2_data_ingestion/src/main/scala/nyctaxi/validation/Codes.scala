package nyctaxi.validation

import nyctaxi.contract.{QualityFlags, SchemaVariant}
import nyctaxi.validation.WorkingRow.{raise, source}
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions.{col, lit}
import org.apache.spark.sql.types.StringType

/** Field block for coded values (contract section "Codes and Zones").
  *
  * Input: the working row and the schema variant of its file.
  * Output: the four coded fields and `request_source`, with their exact source values.
  * Failure: none. An undocumented code keeps its value and raises a flag.
  */
object Codes {
    /** Values documented by the TLC dictionary. An empty string is a value, so it is not documented. */
    private val documented: Vector[(String, Seq[Any])] = Vector(
        "VendorID" -> Seq(1, 2, 6, 7),
        "RatecodeID" -> Seq(1L, 2L, 3L, 4L, 5L, 6L, 99L),
        "payment_type" -> Seq(0L, 1L, 2L, 3L, 4L, 5L, 6L),
        "store_and_fwd_flag" -> Seq("Y", "N")
    )

    /** Publishes every code as recorded. `request_source` has no documented list and is never flagged. */
    def check(variant: SchemaVariant)(rows: DataFrame): DataFrame = {
        val requestSource =
            if (variant.hasRequestSource) source("request_source") else lit(null).cast(StringType)
        rows
            .withColumns(documented.map { case (field, _) => field -> source(field) }.toMap)
            .withColumn("request_source", requestSource)
            .transform(raise(documented.map { case (field, codes) =>
                FlagRule(QualityFlags.unrecognizedCode(field), !col(field).isin(codes: _*))
            }))
    }
}
