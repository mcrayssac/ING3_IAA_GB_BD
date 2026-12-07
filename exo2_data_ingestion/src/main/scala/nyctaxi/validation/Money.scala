package nyctaxi.validation

import java.math.BigDecimal
import nyctaxi.contract.{PublishedRow, QualityFlags}
import nyctaxi.validation.WorkingRow.{raise, source}
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions.{col, udf}

/** What happens to one recorded amount: its exact value, or every reason why it is published as NULL. */
final case class MoneyDecision(
    amount: Option[BigDecimal],
    nonfinite: Boolean = false,
    subcent: Boolean = false,
    outOfRange: Boolean = false
)

/** Field block for the ten dollar amounts (contract section "Money").
  *
  * Input: the working row, whose amounts are doubles.
  * Output: each amount as an exact `decimal(12,2)` with its sign, or NULL with the flags that explain it.
  *   No amount is ever rounded.
  * Failure: none.
  */
object Money {
    private val largestAmount = new BigDecimal("9999999999.99")

    /** Decides on the shortest decimal text that reads back as the same double, as the contract requires. */
    def decide(recorded: Double): MoneyDecision =
        if (recorded.isNaN || recorded.isInfinite) MoneyDecision(None, nonfinite = true)
        else {
            // LIMIT: Double.toString returns the shortest text only since JDK 19. An older JVM could flag a
            // valid amount as subcent, so drivers and executors must keep the project's JDK 21.
            val exact = new BigDecimal(java.lang.Double.toString(recorded))
            val subcent = exact.stripTrailingZeros.scale > 2
            val outOfRange = exact.abs.compareTo(largestAmount) > 0
            val amount = Option.when(!subcent && !outOfRange)(exact)
            MoneyDecision(amount, subcent = subcent, outOfRange = outOfRange)
        }

    // Spark skips the function for a NULL amount, because its parameter is primitive. The decision is then
    // NULL, which publishes NULL and raises nothing.
    private val decision = udf((recorded: Double) => decide(recorded))

    /** Publishes the ten amounts, each decided once and on its own. */
    def check(rows: DataFrame): DataFrame = {
        val amounts = PublishedRow.amounts
        val decided = amounts.map(field => s"${field}_decision" -> field).toMap
        rows
            .withColumns(decided.map { case (name, field) =>
                name -> decision(source(PublishedRow.sourceName(field)))
            })
            .withColumns(decided.map { case (name, field) =>
                field -> col(s"$name.amount").cast(PublishedRow.amountType)
            })
            .transform(raise(amounts.flatMap(field =>
                Seq(
                    FlagRule(QualityFlags.nonfinite(field), col(s"${field}_decision.nonfinite")),
                    FlagRule(QualityFlags.subcent(field), col(s"${field}_decision.subcent")),
                    FlagRule(QualityFlags.outOfRange(field), col(s"${field}_decision.outOfRange"))
                )
            )))
            .drop(decided.keys.toSeq: _*)
    }
}
