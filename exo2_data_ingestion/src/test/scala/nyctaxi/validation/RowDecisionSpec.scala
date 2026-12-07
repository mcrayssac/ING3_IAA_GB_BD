package nyctaxi.validation

import nyctaxi.contract.PublishedRow
import org.scalatest.funsuite.AnyFunSuite

class RowDecisionSpec extends AnyFunSuite with TripFixtures {
    private val rejection = "no_usable_trip_information"

    private def decide(rows: SourceRow*): Seq[(Boolean, Seq[String])] =
        adjudicate(rows: _*).rows.select(WorkingRow.Accepted, "quality_flags").collect().toSeq
            .map(row => row.getBoolean(0) -> row.getSeq[String](1).toSeq)

    test("one usable value of any qualifying kind is enough") {
        val values = Seq[(String, Any)](
            "tpep_pickup_datetime" -> at("2026-06-04T09:00"),
            "tpep_dropoff_datetime" -> at("2026-06-04T09:00"),
            "PULocationID" -> 264,
            "DOLocationID" -> 265,
            "trip_distance" -> 0.0,
            "passenger_count" -> 0L
        ) ++ PublishedRow.amounts.map(field => PublishedRow.sourceName(field) -> 0.0)
        assert(decide(values.map(value => only(value)): _*) == values.map(_ => true -> Seq.empty))
    }

    test("a flagged timestamp still qualifies, because its recorded value is kept") {
        assert(decide(only("tpep_pickup_datetime" -> at("2025-11-02T01:30"))) == Seq(
            true -> Seq("ambiguous_local_time:tpep_pickup_datetime", "pickup_outside_source_month")
        ))
        assert(decide(only("tpep_dropoff_datetime" -> at("2026-03-08T02:30"))) == Seq(
            true -> Seq("nonexistent_local_time:tpep_dropoff_datetime")
        ))
    }

    test("descriptive codes and unmatched zones never qualify, documented or not") {
        val codes = only(
            "VendorID" -> 2,
            "RatecodeID" -> 1L,
            "payment_type" -> 1L,
            "store_and_fwd_flag" -> "N",
            "request_source" -> "A"
        )
        assert(decide(codes, only("PULocationID" -> 999), only()) == Seq(
            false -> Seq(rejection),
            false -> Seq(rejection, "unrecognized_zone:PULocationID"),
            false -> Seq(rejection)
        ))
    }

    test("a row whose only measurements are unusable is rejected with every reason, sorted and distinct") {
        val row = only(
            "VendorID" -> 9,
            "trip_distance" -> Double.PositiveInfinity,
            "passenger_count" -> -1L,
            "tip_amount" -> 12345678901.234,
            "DOLocationID" -> 999
        )
        assert(decide(row) == Seq(false -> Seq(
            "negative:passenger_count",
            rejection,
            "nonfinite:trip_distance",
            "out_of_range:tip_amount",
            "subcent:tip_amount",
            "unrecognized_code:VendorID",
            "unrecognized_zone:DOLocationID"
        )))
    }
}
