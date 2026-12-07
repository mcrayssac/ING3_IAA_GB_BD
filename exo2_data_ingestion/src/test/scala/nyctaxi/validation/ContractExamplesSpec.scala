package nyctaxi.validation

import java.math.BigDecimal
import nyctaxi.contract.{Month, PublishedRow, SourceSchema}
import org.apache.spark.sql.Row
import org.scalatest.funsuite.AnyFunSuite

/** The 20 rows of the "Worked Examples" table of the cleaned data contract, in table order. */
class ContractExamplesSpec extends AnyFunSuite with TripFixtures {
    private val fiveNulls: Seq[(String, Any)] =
        Seq("passenger_count", "RatecodeID", "store_and_fwd_flag", "congestion_surcharge", "airport_fee")
            .map(_ -> null)
    private val flexFare: Seq[(String, Any)] =
        fiveNulls.map { case (field, value) => PublishedRow.sourceName(field) -> value } :+
            "payment_type" -> 0L

    private def times(pickup: String, dropoff: String): Seq[(String, Any)] =
        Seq("tpep_pickup_datetime" -> at(pickup), "tpep_dropoff_datetime" -> at(dropoff))

    private def zones(pickup: Int, dropoff: Int): Seq[(String, Any)] =
        Seq("PULocationID" -> pickup, "DOLocationID" -> dropoff)

    private def duration(seconds: Any): (String, Any) = "trip_duration_seconds" -> seconds

    private def usd(text: String): BigDecimal = new BigDecimal(text)

    private def adjudicated(month: String, row: SourceRow): AdjudicatedMonth = {
        val variant = if (month == "2026-05") SourceSchema.A else SourceSchema.B
        MonthValidation.adjudicate(raw(Seq(row), variant), Month(month), locationIds)
    }

    /** Registers an accepted example: changed source values, published values, and exact sorted flags. */
    private def accepted(name: String, month: String, source: Seq[(String, Any)])(
        published: (String, Any)*
    )(flags: String*): Unit = test(name) {
        val result = adjudicated(month, ordinary(Month(month)) ++ source)
        val Array(row) = result.accepted.collect()
        for ((field, value) <- published) withClue(s"$field: ")(assert(row.getAs[Any](field) == value))
        assert(row.getSeq[String](row.fieldIndex("quality_flags")) == flags)
        assert(row.getAs[String]("source_month") == month)
        assert(result.rejected.isEmpty)
    }

    /** Registers a rejected example, where every field that is not given is NULL. */
    private def rejected(name: String, source: (String, Any)*)(reasons: String*): Unit = test(name) {
        val result = adjudicated("2026-06", only(source: _*))
        assert(result.accepted.isEmpty)
        val values = SourceSchema.B.schema.fieldNames.toSeq.map(source.toMap.getOrElse(_, null))
        assert(result.rejected.collect().toSeq == Seq(Row.fromSeq(values ++ Seq("2026-06", reasons))))
    }

    accepted(
        "May file",
        "2026-05",
        times("2026-05-01T00:27:19", "2026-05-01T00:50:08") ++ zones(132, 170) :+ "total_amount" -> 100.65
    )("request_source" -> null, duration(1369.0), "total_amount" -> usd("100.65"))()

    accepted(
        "Flex Fare",
        "2026-06",
        flexFare ++ times("2026-06-01T00:07:30", "2026-06-01T00:21:58") ++
            Seq("request_source" -> "HV0003", "total_amount" -> 24.94)
    )(fiveNulls ++ Seq(duration(868.0), "request_source" -> "HV0003", "total_amount" -> usd("24.94")): _*)()

    accepted("Official unknown zone", "2026-06", zones(264, 233) :+ "total_amount" -> 22.31)(
        "PULocationID" -> 264,
        "total_amount" -> usd("22.31")
    )()

    accepted("Unmatched zone, synthetic", "2026-06", zones(132, 999))(
        "PULocationID" -> 132,
        "DOLocationID" -> 999
    )("unrecognized_zone:DOLocationID")

    accepted(
        "Negative total",
        "2026-06",
        zones(132, 91) ++ Seq("payment_type" -> 4L, "total_amount" -> -50.9)
    )("total_amount" -> usd("-50.90"))()

    accepted("Month boundary", "2026-05", times("2026-05-31T23:58:52", "2026-06-01T00:30:29"))(
        duration(1897.0)
    )()

    accepted("Pickup outside the file month", "2026-06", times("2026-05-31T23:46:19", "2026-05-31T23:52:24"))(
        duration(365.0),
        "tpep_pickup_datetime" -> at("2026-05-31T23:46:19")
    )("pickup_outside_source_month")

    accepted(
        "Inverted timestamps",
        "2026-06",
        flexFare ++ times("2026-06-04T09:54:00", "2026-06-04T09:36:13") :+ "total_amount" -> 28.67
    )(times("2026-06-04T09:54:00", "2026-06-04T09:36:13") ++
        Seq(duration(null), "total_amount" -> usd("28.67")): _*)("dropoff_before_pickup")

    accepted(
        "Equal timestamps",
        "2026-07",
        times("2026-07-01T00:36:59", "2026-07-01T00:36:59") ++
            Seq("trip_distance" -> 9.62, "total_amount" -> 57.54)
    )(duration(0.0), "trip_distance" -> 9.62, "total_amount" -> usd("57.54"))()

    accepted(
        "Very long distance",
        "2026-05",
        times("2026-05-10T10:00:00", "2026-05-10T10:58:53") ++
            Seq("trip_distance" -> 5071.01, "total_amount" -> 100.65)
    )(duration(3533.0), "trip_distance" -> 5071.01, "total_amount" -> usd("100.65"))(
        "above_review_marker:trip_distance"
    )

    accepted("Across a clock change, synthetic", "2026-03", times("2026-03-08T01:55", "2026-03-08T03:05"))(
        duration(600.0)
    )()

    accepted("Skipped hour, synthetic", "2026-03", times("2026-03-08T02:30", "2026-03-08T03:05"))(
        times("2026-03-08T02:30", "2026-03-08T03:05") :+ duration(null): _*
    )("nonexistent_local_time:tpep_pickup_datetime")

    accepted("Repeated hour, synthetic", "2026-11", times("2026-11-01T00:50", "2026-11-01T01:30"))(
        times("2026-11-01T00:50", "2026-11-01T01:30") :+ duration(null): _*
    )("ambiguous_local_time:tpep_dropoff_datetime")

    accepted(
        "Fraction of a cent, synthetic",
        "2026-06",
        Seq("tip_amount" -> 12.345, "total_amount" -> 40.0)
    )("tip_amount" -> null, "total_amount" -> usd("40.00"))("subcent:tip_amount")

    accepted("Documented unknown code", "2026-07", Seq("RatecodeID" -> 99L, "total_amount" -> 24.0))(
        "RatecodeID" -> 99L,
        "total_amount" -> usd("24.00")
    )()

    accepted("Missing code", "2026-06", Seq("RatecodeID" -> null))("RatecodeID" -> null)()

    accepted("Undocumented code, synthetic", "2026-06", Seq("RatecodeID" -> 42L))("RatecodeID" -> 42L)(
        "unrecognized_code:RatecodeID"
    )

    accepted(
        "Two flags, synthetic",
        "2026-06",
        Seq("trip_distance" -> -2.5, "DOLocationID" -> 999, "total_amount" -> 18.5)
    )("trip_distance" -> null, "DOLocationID" -> 999, "total_amount" -> usd("18.50"))(
        "negative:trip_distance",
        "unrecognized_zone:DOLocationID"
    )

    rejected("No trip information, synthetic", "VendorID" -> 2)("no_usable_trip_information")

    rejected("Several reasons, synthetic", "VendorID" -> 2, "trip_distance" -> -1.0, "DOLocationID" -> 999)(
        "negative:trip_distance",
        "no_usable_trip_information",
        "unrecognized_zone:DOLocationID"
    )
}
