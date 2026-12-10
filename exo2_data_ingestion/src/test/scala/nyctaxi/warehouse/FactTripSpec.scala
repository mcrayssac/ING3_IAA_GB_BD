package nyctaxi.warehouse

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Paths}
import java.time.LocalDate
import nyctaxi.contract.{CleanedContract, Month, QualityFlags, SourceSchema}
import nyctaxi.validation.{MonthValidation, TripFixtures}
import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.functions.lit
import org.apache.spark.sql.types._
import org.scalatest.funsuite.AnyFunSuite

/** The fact rows of the "Worked Examples" table of the dimensional model, the join policy, the calendar,
  * and the agreement of the output with the DDL of `dw.fact_trip`.
  */
class FactTripSpec extends AnyFunSuite with TripFixtures {
    /** Every zone of the examples is in the lookup, and 999 is not. */
    private val zones: Set[Int] = (1 to 265).toSet

    /** `dw.dim_date` of `insertion.sql`, with the two days of the synthetic clock-change examples. */
    private val calendar: Set[LocalDate] =
        MemoryWarehouse.studyPeriod ++ Set(LocalDate.parse("2026-03-08"), LocalDate.parse("2026-11-01"))

    private val keyColumns = Seq(
        "vendor_id",
        "ratecode_id",
        "store_and_fwd_flag",
        "pu_location_id",
        "do_location_id",
        "payment_type"
    )

    private def accepted(month: String, rows: SourceRow*): DataFrame = {
        val variant = if (month == "2026-05") SourceSchema.A else SourceSchema.B
        MonthValidation.adjudicate(raw(rows, variant), Month(month), zones).accepted
    }

    private def facts(month: String, rows: SourceRow*): Seq[Row] =
        FactTrip.from(accepted(month, rows: _*), calendar).collect().toSeq

    /** Source values of the six coded fields, in the key order of the model. */
    private def codes(vendor: Any, ratecode: Any, flag: Any, pickup: Any, dropoff: Any, payment: Any) = Seq(
        "VendorID" -> vendor,
        "RatecodeID" -> ratecode,
        "store_and_fwd_flag" -> flag,
        "PULocationID" -> pickup,
        "DOLocationID" -> dropoff,
        "payment_type" -> payment
    )

    private def times(pickup: String, dropoff: String): Seq[(String, Any)] =
        Seq("tpep_pickup_datetime" -> at(pickup), "tpep_dropoff_datetime" -> at(dropoff))

    private val flexFare: Seq[(String, Any)] =
        Seq("passenger_count", "congestion_surcharge", "Airport_fee").map(_ -> null)

    /** Registers one example: changed source values, then the expected keys in model order, the values of the
      * `_unrecognized` columns that are not NULL, the date key, the hour, and the exact flags.
      */
    private def example(name: String, month: String, source: Seq[(String, Any)])(keys: Any*)(
        unrecognized: Map[String, Any],
        dateKey: Any,
        hour: Any,
        flags: String*
    ): Unit = test(name) {
        val Seq(row) = facts(month, ordinary(Month(month)) ++ source)
        assert(keyColumns.map(column => row.getAs[Any](column)) == keys)
        assert(keyColumns.map(column => row.getAs[Any](s"${column}_unrecognized")) ==
            keyColumns.map(unrecognized.getOrElse(_, null)))
        assert(row.getAs[Any]("pickup_date_key") == dateKey)
        assert(row.getAs[Any]("pickup_hour") == hour)
        assert(row.getSeq[String](row.fieldIndex("quality_flags")) == flags)
        assert(row.getAs[String]("source_month") == month)
    }

    private val none = Map.empty[String, Any]

    example(
        "May file",
        "2026-05",
        codes(2, 2L, "N", 132, 170, 1L) ++ times("2026-05-01T00:27:19", "2026-05-01T00:50:08")
    )(2, 2L, "N", 132, 170, 1L)(none, 20260501, 0)

    example(
        "Flex Fare",
        "2026-06",
        codes(1, null, null, 255, 79, 0L) ++ flexFare ++ times("2026-06-01T00:07:30", "2026-06-01T00:21:58")
    )(1, null, null, 255, 79, 0L)(none, 20260601, 0)

    example(
        "Official unknown zone",
        "2026-06",
        codes(2, 1L, "N", 264, 233, 1L) ++ times("2026-06-01T05:12:00", "2026-06-01T05:40:00")
    )(2, 1L, "N", 264, 233, 1L)(none, 20260601, 5)

    example("Unmatched zone, synthetic", "2026-06", codes(2, 1L, "N", 132, 999, 1L))(
        2,
        1L,
        "N",
        132,
        null,
        1L
    )(
        Map("do_location_id" -> 999),
        20260610,
        10,
        "unrecognized_zone:DOLocationID"
    )

    example(
        "Negative total",
        "2026-06",
        codes(2, 1L, "N", 132, 91, 4L) ++ times("2026-06-01T00:10:00", "2026-06-01T00:25:00") :+
            "total_amount" -> -50.9
    )(2, 1L, "N", 132, 91, 4L)(none, 20260601, 0)

    example(
        "Month boundary",
        "2026-05",
        codes(1, 2L, "N", 132, 230, 1L) ++ times("2026-05-31T23:58:52", "2026-06-01T00:30:29")
    )(1, 2L, "N", 132, 230, 1L)(none, 20260531, 23)

    example(
        "Pickup outside the file month",
        "2026-06",
        codes(2, 1L, "N", 163, 239, 1L) ++ times("2026-05-31T23:46:19", "2026-05-31T23:52:24")
    )(2, 1L, "N", 163, 239, 1L)(none, 20260531, 23, "pickup_outside_source_month")

    example(
        "Inverted timestamps",
        "2026-06",
        codes(6, null, null, 71, 29, 0L) ++ flexFare ++ times("2026-06-04T09:54:00", "2026-06-04T09:36:13")
    )(6, null, null, 71, 29, 0L)(none, 20260604, 9, "dropoff_before_pickup")

    example(
        "Equal timestamps",
        "2026-07",
        codes(7, 1L, "N", 140, 106, 1L) ++ times("2026-07-01T00:36:59", "2026-07-01T00:36:59")
    )(7, 1L, "N", 140, 106, 1L)(none, 20260701, 0)

    example(
        "Very long distance",
        "2026-05",
        codes(2, 2L, "N", 132, 230, 1L) ++ times("2026-05-03T13:10:00", "2026-05-03T14:08:53") :+
            "trip_distance" -> 5071.01
    )(2, 2L, "N", 132, 230, 1L)(none, 20260503, 13, "above_review_marker:trip_distance")

    example("Across a clock change, synthetic", "2026-03", times("2026-03-08T01:55", "2026-03-08T03:05"))(
        2,
        1L,
        "N",
        132,
        170,
        1L
    )(none, 20260308, 1)

    example("Skipped hour, synthetic", "2026-03", times("2026-03-08T02:30", "2026-03-08T03:05"))(
        2,
        1L,
        "N",
        132,
        170,
        1L
    )(none, 20260308, 2, "nonexistent_local_time:tpep_pickup_datetime")

    example("Repeated hour, synthetic", "2026-11", times("2026-11-01T00:50", "2026-11-01T01:30"))(
        2,
        1L,
        "N",
        132,
        170,
        1L
    )(none, 20261101, 0, "ambiguous_local_time:tpep_dropoff_datetime")

    example("Fraction of a cent, synthetic", "2026-06", Seq("tip_amount" -> 12.345))(
        2,
        1L,
        "N",
        132,
        170,
        1L
    )(
        none,
        20260610,
        10,
        "subcent:tip_amount"
    )

    example("Documented unknown code", "2026-07", Seq("RatecodeID" -> 99L))(2, 99L, "N", 132, 170, 1L)(
        none,
        20260710,
        10
    )

    example("Missing code", "2026-06", codes(1, null, null, 255, 79, 0L) ++ flexFare)(
        1,
        null,
        null,
        255,
        79,
        0L
    )(
        none,
        20260610,
        10
    )

    example("Undocumented code, synthetic", "2026-06", Seq("RatecodeID" -> 42L))(2, null, "N", 132, 170, 1L)(
        Map("ratecode_id" -> 42L),
        20260610,
        10,
        "unrecognized_code:RatecodeID"
    )

    example(
        "Two flags, synthetic",
        "2026-06",
        Seq("trip_distance" -> -2.5, "DOLocationID" -> 999)
    )(2, 1L, "N", 132, null, 1L)(
        Map("do_location_id" -> 999),
        20260610,
        10,
        "negative:trip_distance",
        "unrecognized_zone:DOLocationID"
    )

    example(
        "Pickup outside the calendar, July file",
        "2026-07",
        codes(2, 1L, "N", 237, 48, 1L) ++ times("2026-08-05T20:54:00", "2026-08-05T21:04:08")
    )(2, 1L, "N", 237, 48, 1L)(none, null, 20, "pickup_outside_source_month")

    test("rejected rows, such as the two rejected examples, give no fact row") {
        val severalReasons = only("VendorID" -> 2, "trip_distance" -> -1.0, "DOLocationID" -> 999)
        assert(facts("2026-06", only("VendorID" -> 2), severalReasons).isEmpty)
    }

    test("each of the six pairs follows the three cases of the join policy") {
        val Seq(documented, unknown, missing) = facts(
            "2026-06",
            trip(codes(2, 99L, "Y", 265, 1, 5L): _*),
            trip(codes(3, 42L, "", 999, 999, 9L): _*),
            trip(codes(null, null, null, null, null, null): _*)
        )
        assert(keyColumns.map(column => documented.getAs[Any](column)) == Seq(2, 99L, "Y", 265, 1, 5L))
        assert(keyColumns.map(column => documented.getAs[Any](s"${column}_unrecognized")) ==
            keyColumns.map(_ => null))
        assert(documented.getSeq[String](documented.fieldIndex("quality_flags")).isEmpty)
        val governing = Seq(
            QualityFlags.unrecognizedCode("VendorID"),
            QualityFlags.unrecognizedCode("RatecodeID"),
            QualityFlags.unrecognizedCode("store_and_fwd_flag"),
            QualityFlags.unrecognizedZone("PULocationID"),
            QualityFlags.unrecognizedZone("DOLocationID"),
            QualityFlags.unrecognizedCode("payment_type")
        )
        assert(keyColumns.map(column => unknown.getAs[Any](column)) == keyColumns.map(_ => null))
        assert(keyColumns.map(column => unknown.getAs[Any](s"${column}_unrecognized")) ==
            Seq(3, 42L, "", 999, 999, 9L))
        assert(governing.forall(unknown.getSeq[String](unknown.fieldIndex("quality_flags")).contains))
        val all = keyColumns ++ keyColumns.map(_ + "_unrecognized")
        assert(all.map(column => missing.getAs[Any](column)) == all.map(_ => null))
        assert(missing.getSeq[String](missing.fieldIndex("quality_flags")).isEmpty)
    }

    test("the calendar decides the date key only, and a NULL pickup has neither key nor hour") {
        val rows = accepted("2026-06", trip(times("2026-06-10T10:00", "2026-06-10T10:15"): _*))
        val pickupNull = rows.withColumn("tpep_pickup_datetime", lit(null).cast(TimestampNTZType))
        def keyAndHour(input: DataFrame, dates: Set[LocalDate]): (Any, Any) = {
            val Array(row) = FactTrip.from(input, dates).collect()
            (row.getAs[Any]("pickup_date_key"), row.getAs[Any]("pickup_hour"))
        }
        assert(keyAndHour(rows, Set(LocalDate.parse("2026-06-10"))) == ((20260610, 10)))
        assert(keyAndHour(rows, Set(LocalDate.parse("2026-06-11"))) == ((null, 10)))
        assert(keyAndHour(rows, Set.empty) == ((null, 10)))
        assert(keyAndHour(pickupNull, calendar) == ((null, null)))
    }

    test("the session time zone changes no date key, hour, or timestamp") {
        val month = accepted(
            "2026-03",
            trip(times("2026-03-08T02:30", "2026-03-08T03:05"): _*),
            trip(times("2026-03-31T23:58:52", "2026-04-01T00:30:29"): _*),
            trip(times("2026-03-29T02:30", "2026-03-29T03:10"): _*)
        )
        val original = spark.conf.get("spark.sql.session.timeZone")
        def underZone(zone: String): Seq[Row] = {
            spark.conf.set("spark.sql.session.timeZone", zone)
            try FactTrip.from(month, calendar).collect().toSeq
            finally spark.conf.set("spark.sql.session.timeZone", original)
        }
        val reference = underZone("UTC")
        assert(reference.map(_.getAs[Any]("pickup_hour")) == Seq(2, 23, 2))
        for (zone <- Seq("America/New_York", "Europe/Paris", "Pacific/Kiritimati", "Pacific/Pago_Pago"))
            withClue(zone)(assert(underZone(zone) == reference))
    }

    test("the output has the columns, types, order, and nullability of dw.fact_trip in creation.sql") {
        val ddl = new String(Files.readAllBytes(Paths.get("../exo3_sql_olap/creation.sql")), UTF_8)
        val table = ddl.linesIterator.dropWhile(_ != "CREATE TABLE IF NOT EXISTS dw.fact_trip (").drop(1)
            .takeWhile(line => !line.trim.startsWith("CONSTRAINT")).toVector
        assert(table.head == "    trip_id bigint GENERATED ALWAYS AS IDENTITY,")
        val typeNames =
            "integer|bigint|smallint|double precision|numeric\\(12, 2\\)|timestamp|text|text\\[\\]"
        val column = s"    ([a-z_]+) ($typeNames)( NOT NULL)?,"
        val types = Map[String, DataType](
            "integer" -> IntegerType,
            "bigint" -> LongType,
            "smallint" -> ShortType,
            "double precision" -> DoubleType,
            "numeric(12, 2)" -> DecimalType(12, 2),
            "timestamp" -> TimestampNTZType,
            "text" -> StringType,
            "text[]" -> ArrayType(StringType, containsNull = false)
        )
        val expected = StructType(table.tail.map { line =>
            val parts = column.r.unapplySeq(line).getOrElse(fail(s"Unexpected column line: $line"))
            StructField(parts(0), types(parts(1)), nullable = parts(2) == null)
        })
        assert(expected.size == 32 && FactTrip.schema == expected)
        assert(FactTrip.from(accepted("2026-06", ordinary(june)), calendar).schema == expected)
    }

    test("only rows of the contract version that the model implements are loaded") {
        FactTrip.requireContract(CleanedContract.Version)
        val error = intercept[IllegalArgumentException](FactTrip.requireContract(CleanedContract.Version + 1))
        assert(error.getMessage.contains("contract version 1 only, not version 2"))
    }
}
