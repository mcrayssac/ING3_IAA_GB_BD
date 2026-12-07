package nyctaxi.validation

import nyctaxi.contract.{Month, SourceSchema}
import org.apache.spark.sql.Row
import org.scalatest.funsuite.AnyFunSuite

class MonthValidationSpec extends AnyFunSuite with TripFixtures {
    test("an unexpected schema blocks the month before any row is read") {
        val failing = spark.createDataFrame(
            spark.sparkContext.parallelize(Seq(1)).map[Row](_ => throw new IllegalStateException("Row read")),
            SourceSchema.A.schema
        )
        intercept[BlockedMonthException](MonthValidation.adjudicate(failing, june, locationIds))
        assert(MonthValidation.adjudicate(failing, may, locationIds).variant == SourceSchema.A)
    }

    test("identical rows are all kept, accepted or rejected") {
        val month = adjudicate(trip(), only("VendorID" -> 2), trip(), only("VendorID" -> 2))
        assert(month.accepted.count() == 2L && month.accepted.distinct().count() == 1L)
        assert(month.rejected.count() == 2L && month.rejected.distinct().count() == 1L)
    }

    test("results do not depend on the session time zone") {
        val endpoints = Seq(
            "2026-03-08T01:55" -> "2026-03-08T03:05",
            "2026-03-08T02:30" -> "2026-03-08T03:05",
            "2026-11-01T00:50" -> "2026-11-01T01:30",
            "2026-05-31T23:46:19.123456" -> "2026-06-01T00:10",
            "2026-06-30T23:59:59.999999" -> "2026-07-01T00:00:00.000001",
            // Skipped and repeated hours of Paris, which are ordinary times in New York.
            "2026-03-29T02:30" -> "2026-03-29T03:30",
            "2026-10-25T02:30" -> "2026-10-25T02:45"
        )
        val rows = endpoints.map { case (pickup, dropoff) =>
            trip("tpep_pickup_datetime" -> at(pickup), "tpep_dropoff_datetime" -> at(dropoff))
        }
        val previous = spark.conf.get("spark.sql.session.timeZone")
        def resultsIn(zone: String): Seq[Row] = {
            spark.conf.set("spark.sql.session.timeZone", zone)
            adjudicate(rows: _*).rows.collect().toSeq
        }
        try {
            val expected = resultsIn("UTC")
            assert(expected.map(_.getAs[Any]("trip_duration_seconds")) ==
                Seq(600.0, null, null, 1420.876544, 2.0e-6, 3600.0, 900.0))
            for (zone <- Seq("Europe/Paris", "America/New_York", "Pacific/Auckland"))
                withClue(zone)(assert(resultsIn(zone) == expected))
        } finally spark.conf.set("spark.sql.session.timeZone", previous)
    }

    test("case-sensitive resolution gives the same result, with Airport_fee published as airport_fee") {
        spark.conf.set("spark.sql.caseSensitive", "true")
        try {
            val month = adjudicate(trip("Airport_fee" -> 1.75))
            assert(month.accepted.select("airport_fee").head().getDecimal(0).toString == "1.75")
        } finally spark.conf.unset("spark.sql.caseSensitive")
    }

    test("source_month comes from the requested month, never from the pickup") {
        val rows = raw(Seq(ordinary(june)))
        val july = MonthValidation.adjudicate(rows, Month("2026-07"), locationIds)
        assert(july.accepted.select("source_month").head().getString(0) == "2026-07")
        assert(july.accepted.select("quality_flags").head().getSeq[String](0) ==
            Seq("pickup_outside_source_month"))
    }
}
