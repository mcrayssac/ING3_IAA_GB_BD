package nyctaxi.validation

import java.nio.file.Files
import nyctaxi.contract.{StorageKey, StorageLayout}
import nyctaxi.shared.FaultyFileSystem
import org.scalatest.funsuite.AnyFunSuite

/** Storage failures injected between the publication steps, and the replay that repairs each of them. */
class ValidationFailureSpec extends AnyFunSuite with LakeFixtures {
    private val partition = "yellow_tripdata/source_month=2026-06"
    private val summaryFile = "v1/source_month=2026-06/summary.json"

    /** A lake where May and June are published, with one rejected row each. */
    private def published(): LocalLake = {
        val lake = new LocalLake(may -> Seq(ordinary(may), unusable), june -> Seq(ordinary(june), unusable))
        assert(lake.run(may, june).success)
        lake
    }

    /** A normal replay must give a partition that matches its summary, without staging leftovers. */
    private def assertRepaired(lake: LocalLake): Unit = {
        assert(lake.run(june).success)
        val quarantine = lake.summary(june).get.path("quarantine")
        val listed = quarantine.path("objects").findValuesAsText("key")
        assert(lake.outputs(june).keySet == Set(listed.get(0), StorageLayout.validationSummary(june).value))
        assert(listed.size() == 1 && quarantine.path("rows").asLong() == 1L)
        assert(spark.read.parquet(StorageLayout.uri(lake.root, StorageLayout.quarantine(june))).count() == 1L)
        assert(!Files.exists(lake.path(StorageLayout.quarantineStaging(june))))
    }

    test("a failure before the old summary is withdrawn keeps the previous result valid") {
        val lake = published()
        val before = lake.outputs(june)
        val report = FaultyFileSystem.failing("create", "_staging_2026-06")(lake.run(june))
        assert(report.results.map(_.status) == Vector("FAILED"))
        assert(before.forall { case (name, hash) => lake.snapshot.get(name).contains(hash) })
        assertRepaired(lake)
    }

    test("a failure after the old summary is withdrawn leaves no summary until a replay") {
        val steps = Vector(
            "removal of the old partition" -> ("delete" -> partition),
            "move of the staged files" -> ("rename" -> partition),
            "write of the new summary" -> ("create" -> summaryFile)
        )
        for ((step, (operation, fragment)) <- steps) withClue(s"$step: ") {
            val lake = published()
            val witness = lake.outputs(may)
            val report = FaultyFileSystem.failing(operation, fragment)(lake.run(june, may))
            // The next month still runs, and its own replay succeeds.
            assert(report.results.map(_.status) == Vector("FAILED", "OK"))
            assert(report.results.head.message.contains("Injected"))
            assert(lake.summary(june).isEmpty && lake.summary(may).nonEmpty)
            assert(lake.outputs(may).size == witness.size)
            assertRepaired(lake)
        }
    }

    test("leftover staging files of a stopped run never reach the partition") {
        val lake = published()
        lake.put(StorageKey("nyc_quarantine/_staging_2026-06/part-old.snappy.parquet"), Array(1.toByte))
        lake.put(StorageKey("nyc_quarantine/_staging_2026-06/_temporary/0/part"), Array(1.toByte))
        assertRepaired(lake)
    }

    test("a damaged raw object fails its month without touching the previous result") {
        val lake = published()
        val before = lake.outputs(june)
        lake.put(StorageLayout.rawTrip(june), "not a Parquet file".getBytes)
        assert(lake.run(june, may).results.map(_.status) == Vector("FAILED", "OK"))
        assert(lake.outputs(june) == before)
    }
}
