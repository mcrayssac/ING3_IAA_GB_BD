package nyctaxi.validation

import java.io.IOException
import java.time.Instant
import nyctaxi.contract.{StorageKey, StorageLayout}
import nyctaxi.shared.{FaultyFileSystem, Lake, RuntimeVersions}
import org.scalatest.funsuite.AnyFunSuite
import scala.concurrent.duration._

class SummaryStoreSpec extends AnyFunSuite with LakeFixtures {
    private def store(local: LocalLake): SummaryStore =
        new SummaryStore(new Lake(local.root, spark.sparkContext.hadoopConfiguration), 500.millis)

    private lazy val record = ValidationRecord(
        MonthSummary.of(adjudicate(trip())),
        SourceObject(StorageKey("nyc_raw/a"), 1L, "a" * 64),
        "b" * 64,
        QuarantinePartition(StorageLayout.quarantine(june), 0L, Vector.empty),
        RunContext(RuntimeVersions.current, "local[2]", "http://test"),
        Instant.parse("2026-12-07T10:00:00Z")
    )

    test("the state of an interrupted month comes from the summary found in the lake") {
        val lake = new LocalLake()
        val key = StorageLayout.validationSummary(june)
        val first = store(lake)
        assert(first.describeInterrupted(june) == "no summary, no valid result, replay the month")
        first.writeSummary(record)
        // The interruption can arrive just after the write, when the new result is already complete.
        assert(first.describeInterrupted(june) == s"new result complete, summary $key")
        val replay = store(lake)
        assert(replay.describeInterrupted(june) == s"previous result unchanged, summary $key")
        replay.withdrawSummary(june)
        assert(replay.describeInterrupted(june) == "no summary, no valid result, replay the month")
    }

    test("a storage that fails or does not answer gives an unknown state without a long wait") {
        val lake = new LocalLake()
        val summaries = store(lake)
        summaries.writeSummary(record)
        val unknown = "state unknown, replay the month"
        assert(FaultyFileSystem.failing("open", "summary.json")(summaries.describeInterrupted(june)) ==
            unknown)
        val silent = () => { Thread.sleep(5000); new IOException("Too late") }
        val started = System.nanoTime()
        assert(FaultyFileSystem.failing(
            "open",
            "summary.json",
            silent
        )(summaries.describeInterrupted(june)) ==
            unknown)
        assert((System.nanoTime() - started) / 1e9 < 3.0)
    }
}
