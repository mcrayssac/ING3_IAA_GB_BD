package nyctaxi.validation

import org.scalatest.funsuite.AnyFunSuite

class MeasuresSpec extends AnyFunSuite with TripFixtures {
    test("a distance is nulled only when negative or nonfinite, and reviewed only above 1,000 miles") {
        val marker = "above_review_marker:trip_distance"
        val nonfinite = "nonfinite:trip_distance"
        val cases = Seq[(Any, Any, Set[String])](
            (null, null, Set.empty),
            (0.0, 0.0, Set.empty),
            (-0.0, 0.0, Set.empty),
            (9.62, 9.62, Set.empty),
            (1000.0, 1000.0, Set.empty),
            (1000.01, 1000.01, Set(marker)),
            (Double.MaxValue, Double.MaxValue, Set(marker)),
            (-2.5, null, Set("negative:trip_distance")),
            (-Double.MinPositiveValue, null, Set("negative:trip_distance")),
            (Double.NaN, null, Set(nonfinite)),
            (Double.PositiveInfinity, null, Set(nonfinite)),
            (Double.NegativeInfinity, null, Set(nonfinite))
        )
        val results = runBlock(Measures.check, "trip_distance")(
            cases.map { case (recorded, _, _) => trip("trip_distance" -> recorded) }: _*
        )
        assert(results == cases.map { case (_, published, flags) => Seq(published) -> flags })
    }

    test("a passenger count is nulled only when negative, and has no review marker") {
        val recorded = Seq[Any](null, 0L, 1L, 9L, Long.MaxValue, -1L)
        val results = runBlock(Measures.check, "passenger_count")(
            recorded.map(value => trip("passenger_count" -> value)): _*
        )
        assert(results.map(_._1.head) == Seq(null, 0L, 1L, 9L, Long.MaxValue, null))
        assert(results.map(_._2) == Seq.fill(5)(Set.empty) :+ Set("negative:passenger_count"))
    }
}
