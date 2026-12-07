package nyctaxi.validation

import nyctaxi.contract.SourceSchema
import org.apache.spark.sql.Row
import org.apache.spark.sql.functions.{col, lit}
import org.apache.spark.sql.types.StructType
import org.scalatest.funsuite.AnyFunSuite

class WorkingRowSpec extends AnyFunSuite with TripFixtures {
    test("the source row is set aside with its names, types, order, and values") {
        val input = raw(Seq(trip("trip_distance" -> -1.0), only("VendorID" -> 2)))
        val opened = input.transform(WorkingRow.open(june))
        assert(opened.schema("source").dataType == StructType(SourceSchema.B.schema))
        assert(opened.select("source.*").collect().toSeq == input.collect().toSeq)
        assert(opened.select("source_month", "raised_flags").distinct().collect().toSeq ==
            Seq(Row("2026-06", Seq.empty)))
    }

    test("only a true condition raises a flag, and earlier flags are kept") {
        val flags = raw(Seq(trip())).transform(WorkingRow.open(june))
            .transform(WorkingRow.raise(Seq(FlagRule("first", lit(true)))))
            .transform(WorkingRow.raise(Seq(
                FlagRule("no", lit(false)),
                FlagRule("unknown", lit(null).cast("boolean")),
                FlagRule("second", lit(true))
            )))
            .select(col("raised_flags")).head().getSeq[String](0)
        assert(flags == Seq("first", "second"))
    }
}
