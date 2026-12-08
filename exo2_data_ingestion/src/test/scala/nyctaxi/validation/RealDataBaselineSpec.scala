package nyctaxi.validation

import java.math.BigDecimal
import java.nio.file.{Files, Path, Paths}
import nyctaxi.contract.{CleanedContract, Month, PublishedRow, QualityFlags, StorageKey}
import nyctaxi.shared.{Lake, LocalSpark, TemporaryDirectory}
import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.functions._
import org.scalatest.DoNotDiscover
import org.scalatest.funsuite.AnyFunSuite

/** Expected measurements of one pinned file, from the independent profile recorded in the contract. */
final case class Baseline(
    rows: Long,
    flags: Map[String, Long],
    flexFareRows: Long,
    missingRequestSource: Long,
    zeroDurations: Long,
    zeroDistances: Long,
    zeroPassengers: Long,
    negativeTotals: Long
)

/** Runs the validation on the three pinned TLC files, which Git does not hold, publishes the accepted rows to
  * a temporary local lake, and measures the files read back from it.
  *
  * Run it with `testOnly nyctaxi.validation.RealDataBaselineSpec`. `BASELINE_DATA_DIR` replaces the default
  * repository `data/` directory, which holds `raw/` and `reference/tlc/`.
  */
@DoNotDiscover
class RealDataBaselineSpec extends AnyFunSuite with LocalSpark {
    // The forked test JVM starts in the module directory.
    private val data = Paths.get(sys.env.getOrElse("BASELINE_DATA_DIR", "../data")).toAbsolutePath.normalize
    private val flexFareNulls =
        Vector("passenger_count", "RatecodeID", "store_and_fwd_flag", "congestion_surcharge", "airport_fee")

    private val expected = Map(
        "2026-05" ->
            Baseline(4090836L, flags(0L, 14L, 64L), 955371L, 4090836L, 52063L, 113031L, 12533L, 14877L),
        "2026-06" ->
            Baseline(3837248L, flags(1L, 17L, 67L), 1013500L, 2824068L, 49806L, 128106L, 10416L, 14312L),
        "2026-07" ->
            Baseline(3530109L, flags(1L, 46L, 61L), 969727L, 2560692L, 42315L, 128322L, 8602L, 14699L)
    )

    private def flags(inverted: Long, outside: Long, distant: Long): Map[String, Long] =
        QualityFlags.all.map(_ -> 0L).toMap ++ Map(
            "dropoff_before_pickup" -> inverted,
            "pickup_outside_source_month" -> outside,
            "above_review_marker:trip_distance" -> distant
        )

    private def existing(path: Path): Path = {
        assert(Files.isRegularFile(path), s"Missing $path. Retrieve it first, or set BASELINE_DATA_DIR")
        path
    }

    /** Publishes the accepted rows of one month, then reads the cleaned dataset as a consumer does. */
    private def reopened(month: AdjudicatedMonth, rows: Long): DataFrame = {
        val root = TemporaryDirectory.create("baseline-lake-").toUri.toString
        val lake = new Lake(root, spark.sparkContext.hadoopConfiguration)
        val staged = MonthOutputs.stageAccepted(lake, month, rows)
        staged.replace()
        staged.verify()
        spark.read.parquet(lake.uri(StorageKey("nyc_cleaned/yellow_tripdata/")))
    }

    /** Coverage of the month and measurements of its cleaned files, in the shape of the expected baseline. */
    private def measure(month: AdjudicatedMonth, cleaned: DataFrame): Baseline = {
        val summary = MonthSummary.of(month)
        assert(summary.rows.accepted == summary.rows.read && summary.rows.rejected == 0L)
        val Vector(flexFare) = summary.coverage.filter(_.paymentType.contains(0L))
        assert(flexFareNulls.map(flexFare.nonNull.toMap) == flexFareNulls.map(_ => 0L))
        val row = cleaned.agg(
            count_if(col("request_source").isNull),
            count_if(col("trip_duration_seconds") === 0),
            count_if(col("trip_distance") === 0),
            count_if(col("passenger_count") === 0),
            count_if(col("total_amount") < 0)
        ).head()
        val counts = (0 until row.length).map(row.getLong)
        Baseline(
            summary.rows.read,
            summary.flags.toMap,
            flexFare.rows,
            counts(0),
            counts(1),
            counts(2),
            counts(3),
            counts(4)
        )
    }

    /** NULL count and unrounded sum of each source amount, computed on the raw file without engine code. */
    private def sourceAmounts(raw: DataFrame): Vector[(Long, BigDecimal)] = {
        val none = Vector.fill(PublishedRow.amounts.size)(0L -> BigDecimal.ZERO)
        def add(left: Vector[(Long, BigDecimal)], right: Vector[(Long, BigDecimal)]) =
            left.zip(right).map { case ((nulls, sum), (moreNulls, more)) =>
                (nulls + moreNulls, sum.add(more))
            }
        def values(row: Row) = Vector.tabulate(row.length)(index =>
            if (row.isNullAt(index)) 1L -> BigDecimal.ZERO
            else 0L -> new BigDecimal(row.getDouble(index).toString)
        )
        raw.select(PublishedRow.amounts.map(field => col(PublishedRow.sourceName(field))): _*).rdd
            .aggregate(none)((total, row) => add(total, values(row)), add)
    }

    /** NULL count and sum of each published amount. */
    private def publishedAmounts(cleaned: DataFrame): Vector[(Long, BigDecimal)] = {
        val measures =
            PublishedRow.amounts.flatMap(field => Seq(count_if(col(field).isNull), sum(col(field))))
        val row = cleaned.agg(measures.head, measures.tail: _*).head()
        PublishedRow.amounts.indices.toVector.map(index =>
            row.getLong(2 * index) -> row.getDecimal(2 * index + 1)
        )
    }

    for (month <- Month.selected) test(s"$month matches the independent profile and keeps every amount") {
        val lookup =
            existing(data.resolve(s"reference/tlc/${CleanedContract.LookupSnapshotId}/taxi_zone_lookup.csv"))
        val locationIds = ZoneLookup.locationIds(Files.readAllBytes(lookup))
        assert(locationIds == (1 to 265).toSet)
        val raw =
            spark.read.parquet(existing(data.resolve(s"raw/yellow_tripdata_$month.parquet")).toUri.toString)
        val source = sourceAmounts(raw)
        MonthValidation.adjudicate(raw, month, locationIds).persisted { adjudicated =>
            val baseline = expected(month.value)
            val cleaned = reopened(adjudicated, baseline.rows)
            assert(cleaned.columns.toSeq == PublishedRow.schema.fieldNames.toSeq)
            assert(measure(adjudicated, cleaned) == baseline)
            val published = publishedAmounts(cleaned)
            // Equal scales make equality exact. A source fraction of a cent would fail to rescale.
            assert(published == source.map { case (nulls, sum) => nulls -> sum.setScale(2) })
            info(PublishedRow.amounts.zip(published.map(_._2)).mkString("Unchanged sums: ", ", ", ""))
        }
    }
}
