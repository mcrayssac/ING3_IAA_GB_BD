package nyctaxi.validation

import java.nio.file.Files
import nyctaxi.contract.StorageLayout
import nyctaxi.shared.{Digest, Lake}
import org.scalatest.funsuite.AnyFunSuite

class MonthInputsSpec extends AnyFunSuite with LakeFixtures {
    private def inputs(local: LocalLake): MonthInputs =
        new MonthInputs(new Lake(local.root, spark.sparkContext.hadoopConfiguration), Digest.sha256(lookup))

    test("the known zones and the exact raw bytes identify what a month depends on") {
        val lake = new LocalLake()
        lake.put(StorageLayout.rawTrip(june), "raw".getBytes)
        assert(inputs(lake).readZoneLookup().get == locationIds)
        assert(inputs(lake).identifySource(june) ==
            SourceObject(StorageLayout.rawTrip(june), 3L, Digest.sha256("raw".getBytes)))
    }

    test("a missing lookup is kept as a failure, and a missing raw object blocks its month") {
        val lake = new LocalLake()
        Files.delete(lake.path(StorageLayout.zoneLookup))
        assert(inputs(lake).readZoneLookup().failed.get.isInstanceOf[BlockedMonthException])
        intercept[BlockedMonthException](inputs(lake).identifySource(june))
    }
}
