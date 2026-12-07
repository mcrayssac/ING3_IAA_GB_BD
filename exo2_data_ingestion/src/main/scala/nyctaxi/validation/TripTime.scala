package nyctaxi.validation

import java.math.BigDecimal
import java.time.{Duration, Instant, LocalDateTime, YearMonth, ZoneId}
import nyctaxi.contract.{Month, QualityFlags}
import nyctaxi.validation.WorkingRow.{raise, source}
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions.{col, lit, udf, when}

/** New York offsets valid for each recorded endpoint, and the signed time between two unique instants. */
final case class TripClock(
    pickupOffsets: Option[Int],
    dropoffOffsets: Option[Int],
    elapsedSeconds: Option[Double]
)

/** Field block for both timestamps and the derived duration (contract section "Time and Duration").
  *
  * Input: the working row and its source month.
  * Output: both timestamps as recorded, and `trip_duration_seconds` measured between instants.
  * Failure: none. An ambiguous or nonexistent time is kept and flagged, and no offset is ever chosen.
  */
object TripTime {
    // LIMIT: clock changes come from the time-zone data of the running JDK. A future change of the New York
    // rules needs an updated JDK on the driver and the executors.
    private val newYork = ZoneId.of("America/New_York").getRules

    /** Finds the instants behind two wall-clock times. Two offsets mean ambiguous, zero means nonexistent. */
    def resolve(pickup: Option[LocalDateTime], dropoff: Option[LocalDateTime]): TripClock = {
        val elapsed = for (start <- pickup.flatMap(uniqueInstant); end <- dropoff.flatMap(uniqueInstant))
            yield seconds(Duration.between(start, end))
        TripClock(pickup.map(offsets(_).size), dropoff.map(offsets(_).size), elapsed)
    }

    private def offsets(local: LocalDateTime) = newYork.getValidOffsets(local)

    private def uniqueInstant(local: LocalDateTime): Option[Instant] =
        Option.when(offsets(local).size == 1)(local.toInstant(offsets(local).get(0)))

    /** Decimal seconds avoid both a rounded sum and an overflow on timestamps centuries apart. */
    private def seconds(elapsed: Duration): Double =
        BigDecimal.valueOf(elapsed.getSeconds).add(BigDecimal.valueOf(elapsed.getNano.toLong, 9)).doubleValue

    // timestamp_ntz reaches Scala as LocalDateTime, without any conversion through the session time zone.
    private val clock =
        udf((pickup: LocalDateTime, dropoff: LocalDateTime) => resolve(Option(pickup), Option(dropoff)))

    /** Publishes the endpoints unchanged, and the duration only when both instants are unique and ordered. */
    def check(month: Month)(rows: DataFrame): DataFrame = {
        val pickup = "tpep_pickup_datetime"
        val dropoff = "tpep_dropoff_datetime"
        val firstDay = YearMonth.parse(month.value).atDay(1).atStartOfDay
        val inSourceMonth = col(pickup) >= lit(firstDay) && col(pickup) < lit(firstDay.plusMonths(1))
        val elapsed = col("clock.elapsedSeconds")
        rows
            .withColumn(pickup, source(pickup))
            .withColumn(dropoff, source(dropoff))
            .withColumn("clock", clock(col(pickup), col(dropoff)))
            .withColumn("trip_duration_seconds", when(elapsed >= 0, elapsed))
            .transform(raise(Seq(
                FlagRule(QualityFlags.DropoffBeforePickup, elapsed < 0),
                FlagRule(QualityFlags.ambiguousLocalTime(pickup), col("clock.pickupOffsets") === 2),
                FlagRule(QualityFlags.ambiguousLocalTime(dropoff), col("clock.dropoffOffsets") === 2),
                FlagRule(QualityFlags.nonexistentLocalTime(pickup), col("clock.pickupOffsets") === 0),
                FlagRule(QualityFlags.nonexistentLocalTime(dropoff), col("clock.dropoffOffsets") === 0),
                FlagRule(QualityFlags.PickupOutsideSourceMonth, !inSourceMonth)
            )))
            .drop("clock")
    }
}
