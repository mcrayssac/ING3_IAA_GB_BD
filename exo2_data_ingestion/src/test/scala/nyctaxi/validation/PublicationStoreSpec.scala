package nyctaxi.validation

import java.nio.file.Files
import java.time.Instant
import nyctaxi.contract.{StorageKey, StorageLayout}
import nyctaxi.shared.{Lake, RuntimeVersions, VerifiedPartition}
import org.scalatest.funsuite.AnyFunSuite

class PublicationStoreSpec extends AnyFunSuite with LakeFixtures {
    test("a receipt is written at the key of its month, and withdrawn without touching the summary") {
        val lake = new LocalLake()
        val store = new PublicationStore(new Lake(lake.root, spark.sparkContext.hadoopConfiguration))
        // Nothing to withdraw on the first publication of a month.
        store.withdrawReceipt(june)
        val validation = ValidationRecord(
            MonthSummary.of(adjudicate(trip())),
            SourceObject(StorageKey("nyc_raw/a"), 1L, "a" * 64),
            "b" * 64,
            VerifiedPartition(StorageLayout.quarantine(june), 0L, Vector.empty),
            RunContext(RuntimeVersions.current, "local[2]", "http://test"),
            Instant.parse("2026-12-08T10:00:00Z")
        )
        val record =
            PublicationRecord(validation, VerifiedPartition(StorageLayout.cleaned(june), 1L, Vector.empty))
        lake.put(StorageLayout.validationSummary(june), Array(1.toByte))
        store.writeReceipt(record)
        assert(Files.readAllBytes(lake.path(StorageLayout.publicationReceipt(june))).toSeq ==
            PublicationReceiptCodec.toJson(record).toSeq)
        store.withdrawReceipt(june)
        assert(lake.outputs(june).keySet == Set(StorageLayout.validationSummary(june).value))
    }
}
