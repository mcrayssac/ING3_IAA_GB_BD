package nyctaxi.validation

import nyctaxi.contract.{Month, SourceSchema}
import org.apache.spark.sql.types._
import org.scalatest.funsuite.AnyFunSuite

/** The check is pure, so every blocking case runs without a Spark session. */
class SchemaCheckSpec extends AnyFunSuite {
    private val may = Month("2026-05")
    private val june = Month("2026-06")
    private val variantA = SourceSchema.A.schema
    private val variantB = SourceSchema.B.schema

    private def problem(month: Month, schema: StructType): String =
        intercept[BlockedMonthException](SchemaCheck.variantOf(month, schema)).getMessage

    private def without(schema: StructType, name: String): StructType =
        StructType(schema.filter(_.name != name))

    test("both reviewed variants pass, whatever their column order or nullability") {
        assert(SchemaCheck.variantOf(may, variantA) == SourceSchema.A)
        assert(SchemaCheck.variantOf(june, variantB) == SourceSchema.B)
        assert(SchemaCheck.variantOf(june, StructType(variantB.reverse)) == SourceSchema.B)
        assert(SchemaCheck.variantOf(may, StructType(variantA.map(_.copy(nullable = false)))) ==
            SourceSchema.A)
    }

    test("a missing, renamed, retyped, added, or repeated column blocks the month and is named") {
        assert(problem(may, without(variantA, "mta_tax")).contains("mta_tax double missing"))
        val renamed = without(variantA, "Airport_fee").add("airport_fee", DoubleType)
        assert(problem(may, renamed).contains("Airport_fee double missing, airport_fee double not reviewed"))
        val retyped = without(variantA, "passenger_count").add("passenger_count", DoubleType)
        assert(problem(
            may,
            retyped
        ).contains("passenger_count bigint missing, passenger_count double not reviewed"))
        val zoned = without(variantA, "tpep_pickup_datetime").add("tpep_pickup_datetime", TimestampType)
        assert(problem(may, zoned).contains("tpep_pickup_datetime timestamp not reviewed"))
        assert(problem(june, variantB.add("new_fee", DoubleType)).contains("new_fee double not reviewed"))
        assert(problem(june, variantB.add("extra", DoubleType)).contains("extra double not reviewed"))
    }

    test("request_source must be absent in May, present in June, and a string") {
        assert(problem(may, variantB).contains("request_source string not reviewed"))
        assert(problem(june, variantA).contains("request_source string missing"))
        val retyped = variantA.add("request_source", IntegerType)
        assert(problem(june, retyped).contains("request_source int not reviewed"))
    }

    test("a month that the contract does not list is compared with the closest variant") {
        val march = Month("2026-03")
        assert(SchemaCheck.variantOf(march, variantA) == SourceSchema.A)
        assert(SchemaCheck.variantOf(march, variantB) == SourceSchema.B)
        assert(problem(march, without(variantB, "extra")).contains("variant B: extra double missing"))
    }
}
