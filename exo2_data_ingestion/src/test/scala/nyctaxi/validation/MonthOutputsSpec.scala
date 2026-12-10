package nyctaxi.validation

import nyctaxi.contract.{PublishedRow, SourceSchema, StorageLayout}
import nyctaxi.shared.Lake
import org.scalatest.funsuite.AnyFunSuite

class MonthOutputsSpec extends AnyFunSuite with LakeFixtures {
    test("each view goes to its own partition, without the column that the path carries") {
        val local = new LocalLake()
        val lake = new Lake(local.root, spark.sparkContext.hadoopConfiguration)
        val month = adjudicate(trip(), trip(), unusable)
        val outputs = Vector(
            (
                MonthOutputs.stageRejected(lake, month, 1L),
                StorageLayout.quarantine(june),
                SourceSchema.B.schema.fieldNames.toVector :+ "rejection_reasons"
            ),
            (
                MonthOutputs.stageAccepted(lake, month, 2L),
                StorageLayout.cleaned(june),
                PublishedRow.schema.fieldNames.toVector.init
            )
        )
        val staging = Vector(StorageLayout.quarantineStaging(june), StorageLayout.cleanedStaging(june))
        assert(local.outputs(june).keys.forall(name => staging.exists(key => name.startsWith(key.value))))
        for ((staged, partition, columns) <- outputs) {
            staged.replace()
            assert(staged.verify().key == partition)
            assert(spark.read.parquet(lake.uri(partition)).columns.toVector == columns)
        }
    }
}
