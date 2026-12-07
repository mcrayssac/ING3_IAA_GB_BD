package nyctaxi.validation

import nyctaxi.contract.{Month, SchemaVariant, SourceSchema}
import org.apache.spark.sql.types.{DataType, StructType}

/** A month-level rule of the contract failed, so neither branch may publish this month. */
final class BlockedMonthException(message: String) extends RuntimeException(message)

/** Month-level check of the source columns (contract section "Inputs and Month-Level Blocks").
  *
  * Input: the month and the schema read from its file, before any projection or rename.
  * Output: the reviewed variant that the file matches.
  * Failure: a missing, renamed, retyped, or added column throws `BlockedMonthException` listing each one.
  */
object SchemaCheck {
    /** Matches exact, case-sensitive names and Spark types. Column order and nullability never block. */
    def variantOf(month: Month, schema: StructType): SchemaVariant = {
        // LIMIT: only names and types are compared. A change of meaning behind an unchanged column, such as a
        // new fee inside total_amount, is not detected and needs a human review before the month is run.
        val expected = expectedVariant(month, schema)
        val differences = describe("missing", columns(expected.schema).diff(columns(schema))) ++
            describe("not reviewed", columns(schema).diff(columns(expected.schema)))
        if (differences.nonEmpty) throw new BlockedMonthException(
            s"$month differs from schema variant ${expected.name}: ${differences.mkString(", ")}"
        )
        expected
    }

    /** The contract binds each listed month to one variant, so June cannot silently lose `request_source`.
      * A month that the contract does not list yet is compared with the closest variant.
      */
    private def expectedVariant(month: Month, schema: StructType): SchemaVariant =
        SourceSchema.variants.find(_.months.contains(month)).getOrElse(
            if (schema.fieldNames.contains("request_source")) SourceSchema.B else SourceSchema.A
        )

    private def columns(schema: StructType): Seq[(String, DataType)] =
        schema.fields.toSeq.map(field => field.name -> field.dataType)

    private def describe(problem: String, columns: Seq[(String, DataType)]): Seq[String] =
        columns.map { case (name, dataType) => s"$name ${dataType.simpleString} $problem" }
}
