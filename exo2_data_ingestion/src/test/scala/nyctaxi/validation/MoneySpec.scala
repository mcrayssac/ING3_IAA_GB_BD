package nyctaxi.validation

import java.math.BigDecimal
import nyctaxi.contract.PublishedRow
import org.scalatest.funsuite.AnyFunSuite

class MoneySpec extends AnyFunSuite with TripFixtures {
    /** Recorded double, published text or None, and the expected flag prefixes. */
    private val cases = Vector[(Double, Option[String], Set[String])](
        (7053.5, Some("7053.50"), Set.empty),
        (-50.9, Some("-50.90"), Set.empty),
        (0.0, Some("0.00"), Set.empty),
        (-0.0, Some("0.00"), Set.empty),
        (0.01, Some("0.01"), Set.empty),
        // 1.15 * 100 is 114.99999999999999, so a decision on a product would misjudge it.
        (1.15, Some("1.15"), Set.empty),
        (1.0e7, Some("10000000.00"), Set.empty),
        (9999999999.99, Some("9999999999.99"), Set.empty),
        (-9999999999.99, Some("-9999999999.99"), Set.empty),
        (12.345, None, Set("subcent")),
        (0.1 + 0.2, None, Set("subcent")),
        (1e-20, None, Set("subcent")),
        (Double.MinPositiveValue, None, Set("subcent")),
        (1e10, None, Set("out_of_range")),
        (-1e10, None, Set("out_of_range")),
        (Double.MaxValue, None, Set("out_of_range")),
        (12345678901.234, None, Set("subcent", "out_of_range")),
        (9999999999.994, None, Set("subcent", "out_of_range")),
        (Double.NaN, None, Set("nonfinite")),
        (Double.PositiveInfinity, None, Set("nonfinite")),
        (Double.NegativeInfinity, None, Set("nonfinite"))
    )

    test("the decision keeps exact cents and explains every other amount, without Spark") {
        for ((recorded, published, flags) <- cases) withClue(s"$recorded: ") {
            val decision = Money.decide(recorded)
            assert(decision.amount.map(_.setScale(2)) == published.map(new BigDecimal(_)))
            val raised = Map(
                "nonfinite" -> decision.nonfinite,
                "subcent" -> decision.subcent,
                "out_of_range" -> decision.outOfRange
            )
            assert(raised.filter(_._2).keySet == flags)
        }
    }

    test("every cent amount up to 1,000 dollars converts to itself, with its sign") {
        for (cents <- -100000L to 100000L) {
            val exact = BigDecimal.valueOf(cents, 2)
            assert(Money.decide(exact.doubleValue).amount.exists(_.compareTo(exact) == 0))
        }
    }

    test("Spark publishes the same decisions, and a NULL amount stays NULL without a flag") {
        val results = runBlock(Money.check, "tip_amount")(
            cases.map { case (recorded, _, _) => trip("tip_amount" -> recorded) } :+
                trip("tip_amount" -> null): _*
        )
        assert(results == cases.map { case (_, published, flags) =>
            Seq(published.map(new BigDecimal(_)).orNull) -> flags.map(_ + ":tip_amount")
        } :+ (Seq(null) -> Set.empty))
    }

    test("the ten amounts are decided independently, with flags using published names") {
        val sources = PublishedRow.amounts.map(PublishedRow.sourceName)
        val subcent = trip(sources.map(_ -> 0.005): _*)
        val valid = trip(sources.zipWithIndex.map { case (name, index) => name -> index.toDouble }: _*)
        val results = runBlock(Money.check, PublishedRow.amounts: _*)(subcent, valid)
        assert(results.head == Seq.fill(10)(null) -> PublishedRow.amounts.map("subcent:" + _).toSet)
        assert(results(1) == (0 until 10).map(index => BigDecimal.valueOf(index * 100L, 2)) -> Set.empty)
    }
}
