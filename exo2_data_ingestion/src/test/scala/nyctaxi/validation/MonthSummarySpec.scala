package nyctaxi.validation

import nyctaxi.contract.{PublishedRow, QualityFlags, SourceSchema}
import org.scalatest.funsuite.AnyFunSuite

/** Every expected number below is counted by hand from the listed rows. */
class MonthSummarySpec extends AnyFunSuite with TripFixtures {
    private def summary(rows: SourceRow*): MonthSummary = adjudicate(rows: _*).persisted(MonthSummary.of)

    private def raised(summary: MonthSummary): Map[String, Long] = summary.flags.filter(_._2 > 0).toMap

    test("coverage counts present published values among the accepted rows of one payment type") {
        val result = summary(Seq[Any](null, 0.0, -1.0, 2.0).map(value => trip("trip_distance" -> value)): _*)
        assert(result.rows == RowCounts(4L, 4L, 0L))
        assert(raised(result) == Map("negative:trip_distance" -> 1L))
        val Vector(group) = result.coverage
        assert(group.paymentType.contains(1L) && group.rows == 4L)
        assert(group.nonNull.map(_._1) == PublishedRow.schema.fieldNames.toVector)
        assert(group.nonNull.toMap ==
            PublishedRow.schema.fieldNames.map(_ -> 4L).toMap + ("trip_distance" -> 2L))
        assert(group.matchedZones == Vector("PULocationID" -> 4L, "DOLocationID" -> 4L))
    }

    test("a row is grouped by its exact payment type, and a present key differs from a known zone") {
        val result = summary(
            trip("payment_type" -> null, "PULocationID" -> null),
            trip("payment_type" -> null, "PULocationID" -> 999),
            trip("payment_type" -> 42L, "DOLocationID" -> 999),
            trip("payment_type" -> 0L, "passenger_count" -> null),
            // Rejected, so it counts in no coverage group.
            only("payment_type" -> 0L, "PULocationID" -> 999)
        )
        assert(result.coverage.map(group => group.paymentType -> group.rows) ==
            Vector(Some(0L) -> 1L, Some(42L) -> 1L, None -> 2L))
        val Vector(flexFare, unrecognized, missing) = result.coverage
        assert(flexFare.nonNull.toMap.apply("passenger_count") == 0L)
        assert(unrecognized.nonNull.toMap.apply("DOLocationID") == 1L)
        assert(unrecognized.matchedZones.toMap == Map("PULocationID" -> 1L, "DOLocationID" -> 0L))
        assert(missing.nonNull.toMap.apply("payment_type") == 0L)
        assert(missing.nonNull.toMap.apply("PULocationID") == 1L)
        assert(missing.matchedZones.toMap == Map("PULocationID" -> 0L, "DOLocationID" -> 2L))
        assert(raised(result) == Map(
            "unrecognized_code:payment_type" -> 1L,
            "unrecognized_zone:PULocationID" -> 2L,
            "unrecognized_zone:DOLocationID" -> 1L,
            "no_usable_trip_information" -> 1L
        ))
    }

    test("a rejected row counts once and contributes to each of its flags") {
        val unusable = only("VendorID" -> 2, "trip_distance" -> -1.0, "DOLocationID" -> 999)
        val result = summary(unusable, unusable, trip("trip_distance" -> -2.5))
        assert(result.rows == RowCounts(3L, 1L, 2L))
        assert(raised(result) == Map(
            "negative:trip_distance" -> 3L,
            "unrecognized_zone:DOLocationID" -> 2L,
            "no_usable_trip_information" -> 2L
        ))
        assert(result.flags.map(_._1) == QualityFlags.all)
    }

    test("an empty month and the variant of the file are summarized too") {
        val result = summary()
        assert(result.rows == RowCounts(0L, 0L, 0L) && result.coverage.isEmpty && raised(result).isEmpty)
        val variantA = MonthValidation.adjudicate(raw(Seq(ordinary(may)), SourceSchema.A), may, locationIds)
        val first = variantA.persisted(MonthSummary.of)
        assert(first.month == may && first.variant == SourceSchema.A)
        assert(first.coverage.head.nonNull.toMap.apply("request_source") == 0L)
    }

    test("contradictory counts cannot become a summary") {
        intercept[IllegalArgumentException](RowCounts(3L, 1L, 1L))
        val valid = summary(trip(), only())
        intercept[IllegalArgumentException](valid.copy(rows = RowCounts(2L, 2L, 0L)))
        intercept[IllegalArgumentException](valid.copy(coverage = Vector.empty))
        intercept[IllegalArgumentException](valid.copy(flags = Vector.empty))
    }
}
