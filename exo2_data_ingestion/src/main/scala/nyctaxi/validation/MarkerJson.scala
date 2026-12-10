package nyctaxi.validation

import com.fasterxml.jackson.core.util.{DefaultIndenter, DefaultPrettyPrinter}
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.node.ObjectNode
import nyctaxi.contract.{CleanedContract, StorageLayout}
import nyctaxi.shared.VerifiedPartition

/** JSON parts common to the validation summary and the publication receipt (interface I5).
  *
  * Input: a `ValidationRecord`, and the fields that only one of the two documents has.
  * Output: JSON with four-space indentation. Field names and their order are part of both published formats.
  *   Credentials are never recorded.
  * Failure: none.
  */
private[validation] object MarkerJson {
    private val mapper = new ObjectMapper()

    /** Writes the identity and inputs of a month, then `content`, then the runtime and completion time. */
    def document(formatVersion: Int, record: ValidationRecord)(content: ObjectNode => Unit): Array[Byte] = {
        val root = mapper.createObjectNode().put("formatVersion", formatVersion)
            .put("contractVersion", CleanedContract.Version).put("sourceMonth", record.summary.month.value)
        writeInputs(root, record)
        content(root)
        writeCompletion(root, record)
        val indenter = new DefaultIndenter("    ", "\n")
        val printer = new DefaultPrettyPrinter().withObjectIndenter(indenter).withArrayIndenter(indenter)
        mapper.writer(printer).writeValueAsBytes(root)
    }

    /** The partition and the exact files it holds, so a reader can detect a later change. */
    def writePartition(node: ObjectNode, partition: VerifiedPartition): Unit = {
        node.put("partitionKey", partition.key.value).put("rows", partition.rows)
        val objects = node.putArray("objects")
        partition.objects.foreach(file =>
            objects.addObject().put("key", file.key.value).put("bytes", file.bytes)
        )
    }

    /** The raw object and the zone lookup that the result depends on. */
    private def writeInputs(root: ObjectNode, record: ValidationRecord): Unit = {
        root.putObject("source").put("key", record.source.key.value).put("bytes", record.source.bytes)
            .put("sha256", record.source.sha256).put("schemaVariant", record.summary.variant.name)
        root.putObject("reference").put("snapshotId", CleanedContract.LookupSnapshotId)
            .put("lookupKey", StorageLayout.zoneLookup.value).put("lookupSha256", record.lookupSha256)
    }

    /** Where the run took place and when its outputs were verified. */
    private def writeCompletion(root: ObjectNode, record: ValidationRecord): Unit = {
        val runtime = record.runtime
        root.putObject("runtime").put("spark", runtime.versions.spark).put("scala", runtime.versions.scala)
            .put("java", runtime.versions.java).put("sparkMaster", runtime.master)
            .put("endpoint", runtime.endpoint)
        root.put("completedAt", record.completedAt.toString)
    }
}
