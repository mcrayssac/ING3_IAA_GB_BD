package nyctaxi.validation

import nyctaxi.contract.Month
import org.scalatest.funsuite.AnyFunSuite

class TripTimeSpec extends AnyFunSuite with TripFixtures {
    private def resolve(pickup: String, dropoff: String): TripClock =
        TripTime.resolve(Option(pickup).map(at), Option(dropoff).map(at))

    /** Runs the block in one month and returns duration and flags, checking that endpoints never change. */
    private def check(month: String, pickup: String, dropoff: String): (Option[Any], Set[String]) = {
        val endpoints = Seq(pickup, dropoff).map(text => Option(text).map(at).orNull)
        val fields = Seq("tpep_pickup_datetime", "tpep_dropoff_datetime")
        val block = TripTime.check(Month(month)) _
        val (values, flags) =
            runBlock(block, fields :+ "trip_duration_seconds": _*)(trip(fields.zip(endpoints): _*)).head
        assert(values.take(2) == endpoints)
        Option(values(2)) -> flags
    }

    test("wall-clock times resolve to zero, one, or two New York offsets, without Spark") {
        assert(resolve("2026-03-08T01:59:59.999999", "2026-03-08T03:00") ==
            TripClock(Some(1), Some(1), Some(1.0e-6)))
        assert(resolve("2026-03-08T02:00", "2026-03-08T02:59:59.999999") == TripClock(Some(0), Some(0), None))
        assert(resolve("2026-11-01T01:00", "2026-11-01T01:59:59.999999") == TripClock(Some(2), Some(2), None))
        assert(resolve("2026-11-01T00:59:59", "2026-11-01T02:00") ==
            TripClock(Some(1), Some(1), Some(7201.0)))
        assert(resolve("2026-06-01T00:00", null) == TripClock(Some(1), None, None))
        assert(resolve(null, null) == TripClock(None, None, None))
    }

    test("elapsed time keeps microseconds and does not overflow on absurd timestamps") {
        assert(resolve(
            "2026-06-01T00:00:00.000001",
            "2026-06-01T00:22:49.250002"
        ).elapsedSeconds.contains(1369.250001))
        assert(resolve("2026-06-01T00:00:00.000001", "2026-06-01T00:00").elapsedSeconds.contains(-1.0e-6))
        assert(resolve("-290000-01-01T00:00", "+290000-01-01T00:00").elapsedSeconds.exists(_ > 1.8e13))
    }

    test("the duration is zero, positive, or NULL with its reason") {
        assert(check("2026-06", "2026-06-04T09:00", "2026-06-04T09:00") == Some(0.0) -> Set.empty)
        assert(check("2026-06", "2026-06-04T09:00:00.5", "2026-06-04T09:00:01.75") == Some(1.25) -> Set.empty)
        assert(check("2026-06", "2026-06-04T09:54", "2026-06-04T09:36:13") ==
            None -> Set("dropoff_before_pickup"))
        assert(check("2026-06", "2026-06-04T09:00:00.000001", "2026-06-04T09:00") ==
            None -> Set("dropoff_before_pickup"))
    }

    test("a missing endpoint leaves the duration NULL without a flag") {
        assert(check("2026-06", null, "2026-06-04T09:00") == None -> Set.empty)
        assert(check("2026-06", "2026-06-04T09:00", null) == None -> Set.empty)
        assert(check("2026-06", null, null) == None -> Set.empty)
    }

    test("clock changes give elapsed time, or one flag per unresolved endpoint") {
        val pickup = "tpep_pickup_datetime"
        val dropoff = "tpep_dropoff_datetime"
        assert(check("2026-03", "2026-03-08T01:55", "2026-03-08T03:05") == Some(600.0) -> Set.empty)
        assert(check("2026-11", "2026-11-01T00:50", "2026-11-01T02:10") == Some(8400.0) -> Set.empty)
        assert(check("2026-03", "2026-03-08T02:30", "2026-03-08T02:10") ==
            None -> Set(s"nonexistent_local_time:$pickup", s"nonexistent_local_time:$dropoff"))
        assert(check("2026-11", "2026-11-01T01:30", "2026-11-01T01:10") ==
            None -> Set(s"ambiguous_local_time:$pickup", s"ambiguous_local_time:$dropoff"))
        // No order is deduced from an ambiguous endpoint, even when the wall clocks look reversed.
        assert(check("2026-11", "2026-11-01T01:30", "2026-11-01T00:10") ==
            None -> Set(s"ambiguous_local_time:$pickup"))
    }

    test("the pickup month is compared on the wall clock, independently of the duration") {
        val outside = Set("pickup_outside_source_month")
        assert(check("2026-06", "2026-06-01T00:00", "2026-06-01T00:10") == Some(600.0) -> Set.empty)
        assert(check("2026-06", "2026-06-30T23:59:59.999999", "2026-07-01T00:10")._2 == Set.empty)
        assert(check("2026-06", "2026-05-31T23:59:59.999999", "2026-06-01T00:10")._2 == outside)
        assert(check("2026-06", "2026-07-01T00:00", "2026-07-01T00:10") == Some(600.0) -> outside)
        assert(check("2026-06", "2025-06-15T00:00", null) == None -> outside)
        assert(check("2026-12", "2027-01-01T00:00", "2026-12-31T23:00") ==
            None -> (outside + "dropoff_before_pickup"))
        assert(check("2026-11", "2026-03-08T02:30", null)._2 ==
            outside + "nonexistent_local_time:tpep_pickup_datetime")
    }
}
