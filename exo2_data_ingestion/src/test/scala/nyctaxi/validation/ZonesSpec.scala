package nyctaxi.validation

import org.scalatest.funsuite.AnyFunSuite

class ZonesSpec extends AnyFunSuite with TripFixtures {
    test("keys are kept, matched, and flagged independently of each other") {
        val pairs =
            Seq[(Any, Any)](132 -> 170, 264 -> 265, 132 -> 999, 0 -> 91, 999 -> -1, (null, 170), (null, null))
        val results = runBlock(
            Zones.check(locationIds),
            "PULocationID",
            "DOLocationID",
            WorkingRow.PickupZoneMatched,
            WorkingRow.DropoffZoneMatched
        )(pairs.map { case (pickup, dropoff) =>
            trip("PULocationID" -> pickup, "DOLocationID" -> dropoff)
        }: _*)
        val pickupFlag = "unrecognized_zone:PULocationID"
        val dropoffFlag = "unrecognized_zone:DOLocationID"
        assert(results == Seq(
            Seq(132, 170, true, true) -> Set.empty,
            Seq(264, 265, true, true) -> Set.empty,
            Seq(132, 999, true, false) -> Set(dropoffFlag),
            Seq(0, 91, false, true) -> Set(pickupFlag),
            Seq(999, -1, false, false) -> Set(pickupFlag, dropoffFlag),
            Seq(null, 170, false, true) -> Set.empty,
            Seq(null, null, false, false) -> Set.empty
        ))
    }
}
