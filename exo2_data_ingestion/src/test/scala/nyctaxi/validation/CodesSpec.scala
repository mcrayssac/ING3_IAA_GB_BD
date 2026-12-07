package nyctaxi.validation

import nyctaxi.contract.SourceSchema
import org.scalatest.funsuite.AnyFunSuite

class CodesSpec extends AnyFunSuite with TripFixtures {
    private val fields = Seq("VendorID", "RatecodeID", "payment_type", "store_and_fwd_flag")

    /** Checks one field with several values, each in its own row. */
    private def flagged(field: String, values: Any*): Seq[Any] = {
        val results =
            runBlock(Codes.check(SourceSchema.B), field)(values.map(value => trip(field -> value)): _*)
        assert(results.map(_._1.head) == values, "A code keeps its recorded value")
        assert(results.forall { case (_, flags) => flags.subsetOf(Set(s"unrecognized_code:$field")) })
        results.collect { case (Seq(value), flags) if flags.nonEmpty => value }
    }

    test("only undocumented codes are flagged, and every value is kept") {
        assert(flagged("VendorID", 0, 1, 2, 3, 4, 5, 6, 7, 8, null) == Seq(0, 3, 4, 5, 8))
        assert(flagged("RatecodeID", 0L, 1L, 2L, 3L, 4L, 5L, 6L, 7L, 98L, 99L, null) == Seq(0L, 7L, 98L))
        assert(flagged("payment_type", -1L, 0L, 1L, 2L, 3L, 4L, 5L, 6L, 7L, null) == Seq(-1L, 7L))
    }

    test("strings are compared exactly, without trimming or case folding") {
        assert(flagged("store_and_fwd_flag", "Y", "N", "", "y", "N ", null) == Seq("", "y", "N "))
    }

    test("request_source keeps any value without a flag, and is NULL when the file has no such column") {
        val values = Seq("HV0003", "", "never seen", null)
        val results = runBlock(Codes.check(SourceSchema.B), "request_source")(
            values.map(value => trip("request_source" -> value)): _*
        )
        assert(results == values.map(value => Seq(value) -> Set.empty))
        val absent = raw(Seq(trip()), SourceSchema.A)
            .transform(WorkingRow.open(may)).transform(Codes.check(SourceSchema.A))
        assert(absent.select("request_source").head().isNullAt(0))
    }

    test("each undocumented code of a row has its own flag") {
        val row =
            trip("VendorID" -> 9, "RatecodeID" -> 42L, "payment_type" -> 9L, "store_and_fwd_flag" -> "?")
        assert(runBlock(Codes.check(SourceSchema.B))(row).head._2 ==
            fields.map("unrecognized_code:" + _).toSet)
    }
}
