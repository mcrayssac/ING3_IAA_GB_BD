package nyctaxi.validation

import nyctaxi.contract.{StorageKey, StorageLayout}
import nyctaxi.shared.Lake
import org.scalatest.funsuite.AnyFunSuite

class QuarantineSpec extends AnyFunSuite with LakeFixtures {
    private def quarantine(local: LocalLake): Quarantine =
        new Quarantine(spark, new Lake(local.root, spark.sparkContext.hadoopConfiguration))

    test("staging refuses a row count that differs from the summary, before the partition changes") {
        val lake = new LocalLake()
        val month = adjudicate(trip(), unusable)
        assert(intercept[IllegalArgumentException](quarantine(lake).stage(month, 2L)).getMessage
            .contains("_staging_2026-06/yellow_tripdata/ holds 1 rows instead of 2"))
        assert(lake.outputs(june).keys.forall(_.startsWith("nyc_quarantine/_staging_2026-06/")))
    }

    test(
        "the replaced partition holds the staged files only, and one without rows when nothing is rejected"
    ) {
        val lake = new LocalLake()
        val partition = StorageLayout.quarantine(june)
        lake.put(StorageKey(s"${partition}part-old.parquet"), Array(1.toByte))
        lake.put(StorageKey(s"${partition}nested/part-old.parquet"), Array(1.toByte))
        quarantine(lake).stage(adjudicate(trip(), trip()), 0L)
        val files = quarantine(lake).replace(june)
        assert(lake.outputs(june).keySet == files.map(_.key.value).toSet && files.size == 1)
        assert(quarantine(lake).verify(june, files, 0L) == QuarantinePartition(partition, 0L, files))
    }

    test("verification refuses an extra, missing, or short partition") {
        val lake = new LocalLake()
        quarantine(lake).stage(adjudicate(unusable), 1L)
        val files = quarantine(lake).replace(june)
        intercept[IllegalArgumentException](quarantine(lake).verify(june, files, 2L))
        intercept[IllegalArgumentException](quarantine(lake).verify(june, Vector.empty, 1L))
        lake.put(StorageKey(s"${StorageLayout.quarantine(june)}part-late.parquet"), Array(1.toByte))
        intercept[IllegalArgumentException](quarantine(lake).verify(june, files, 1L))
    }
}
