package nyctaxi.validation

import java.io.{IOException, InterruptedIOException}
import nyctaxi.contract.{Month, StorageLayout}
import nyctaxi.shared.FaultyFileSystem.failing
import org.scalatest.funsuite.AnyFunSuite

/** An interruption during the second of three months, observed at different points of its publication. */
class ValidationInterruptionSpec extends AnyFunSuite with LakeFixtures {
    private val july = Month("2026-07")
    private val summaryKey = StorageLayout.validationSummary(june)
    private val okMay = "2026-05: OK read 2, accepted 1, rejected 1, summary " +
        "nyc_metadata/tlc/validation/v1/source_month=2026-05/summary.json"

    /** What storage throws to an interrupted thread. The thread flag is already cleared at that point. */
    private val stopped = () => new InterruptedIOException("Thread interrupted")

    /** An interruption that leaves only the thread flag, with an unrelated error. */
    private val flagged = () => { Thread.currentThread().interrupt(); new IOException("Connection reset") }

    private def published(): LocalLake = {
        val lake = new LocalLake(Month.selected.map(month => month -> Seq(ordinary(month), unusable)): _*)
        assert(lake.run(Month.selected: _*).success)
        lake.logged.clear()
        lake
    }

    /** Runs the three months, clears the pending interruption, and returns the report lines. */
    private def interruptedRun(lake: LocalLake): Vector[String] = {
        val report = lake.run(Month.selected: _*)
        assert(Thread.interrupted(), "The interruption stays pending until the run is reported")
        assert(report.interrupted && !report.success)
        report.results.map(_.toString)
    }

    test("before the summary is withdrawn, the report says that the previous result is unchanged") {
        val lake = published()
        val before = lake.outputs(june) ++ lake.outputs(july)
        val unchanged = s"2026-06: INTERRUPTED previous result unchanged, summary $summaryKey"
        for (interruption <- Vector(stopped, flagged)) {
            lake.logged.clear()
            val lines = failing("delete", "_staging_2026-06", interruption)(interruptedRun(lake))
            assert(lines == Vector(okMay, unchanged, "2026-07: NOT STARTED"))
            // A month that never started has no progress line.
            assert(lake.logged.toVector == Vector("2026-05: STARTED", okMay, "2026-06: STARTED", unchanged))
            assert(lake.outputs(june) ++ lake.outputs(july) == before)
        }
    }

    test("after the summary is withdrawn, the report asks for a replay, which repairs the month") {
        val lake = published()
        val untouched = lake.outputs(july)
        val lines =
            failing("rename", "yellow_tripdata/source_month=2026-06", stopped)(interruptedRun(lake))
        assert(lines == Vector(
            okMay,
            "2026-06: INTERRUPTED no summary, no valid result, replay the month",
            "2026-07: NOT STARTED"
        ))
        assert(lake.summary(june).isEmpty && lake.outputs(july) == untouched)
        assert(lake.run(june).success && lake.summary(june).nonEmpty)
    }

    test("a publication interrupted around its markers is reported from what the lake holds") {
        val lake = published()
        assert(lake.publish(june).success)
        val before = lake.outputs(june)
        val receipt = StorageLayout.publicationReceipt(june)
        def interruptedPublication(operation: String, fragment: String): String = {
            // The local bulk delete keeps only the text of an error, so the thread flag must carry the
            // interruption.
            val report = failing(operation, fragment, flagged)(lake.publish(june, july))
            assert(Thread.interrupted() && report.results(1).toString == "2026-07: NOT STARTED")
            report.results.head.message
        }
        // Both markers and both partitions are still the previous ones.
        assert(interruptedPublication("delete", "nyc_cleaned/_staging_2026-06") ==
            s"previous result unchanged, summary $summaryKey")
        assert(before.forall { case (name, hash) => lake.snapshot.get(name).contains(hash) })
        val replay = "no summary, no valid result, replay the month"
        // Between the two withdrawals, the old receipt still describes the untouched cleaned rows.
        assert(interruptedPublication("delete", receipt.value) == replay)
        assert(lake.summary(june).isEmpty &&
            lake.outputs(june).get(receipt.value) == before.get(receipt.value))
        assert(interruptedPublication("rename", "nyc_cleaned/yellow_tripdata/source_month=2026-06") == replay)
        assert(lake.summary(june).isEmpty && lake.receipt(june).isEmpty)
        assert(lake.publish(june).success && lake.summary(june).nonEmpty && lake.receipt(june).nonEmpty)
    }

    test("when the lake cannot be read after the interruption, the state is unknown") {
        val lake = published()
        val lines = failing("delete", "_staging_2026-06", stopped) {
            failing("open", "source_month=2026-06/summary.json")(interruptedRun(lake))
        }
        assert(lines(1) == "2026-06: INTERRUPTED state unknown, replay the month")
    }

    test("an interruption before the first month starts none of them") {
        val lake = published()
        val before = lake.snapshot
        val none = Month.selected.map(month => s"$month: NOT STARTED")
        assert(failing("open", "taxi_zone_lookup.csv", stopped)(interruptedRun(lake)) == none)
        Thread.currentThread().interrupt()
        assert(interruptedRun(lake) == none)
        assert(lake.logged.isEmpty && lake.snapshot == before)
    }

    test("every ending of a month is logged as soon as it happens, in order") {
        val lake = published()
        lake.put(StorageLayout.rawTrip(june), "not a Parquet file".getBytes)
        java.nio.file.Files.delete(lake.path(StorageLayout.rawTrip(july)))
        val report = lake.run(july, june, may)
        val endings = report.results.map(_.toString)
        assert(report.results.map(_.status) == Vector("BLOCKED", "FAILED", "OK"))
        assert(lake.logged.toVector == Vector(
            "2026-07: STARTED",
            endings(0),
            "2026-06: STARTED",
            endings(1),
            "2026-05: STARTED",
            endings(2)
        ))
    }
}
