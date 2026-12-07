package nyctaxi.validation

import com.fasterxml.jackson.core.util.{DefaultIndenter, DefaultPrettyPrinter}
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.node.ObjectNode
import java.time.Instant
import nyctaxi.contract.{CleanedContract, StorageKey, StorageLayout}
import nyctaxi.shared.RuntimeVersions

/** Raw object that was validated, with the size and SHA-256 of the bytes read. */
final case class SourceObject(key: StorageKey, bytes: Long, sha256: String)

/** Where a validation ran. The endpoint is the one seen by the driver. */
final case class RunContext(versions: RuntimeVersions, master: String, endpoint: String)

/** Everything the published summary of one month records. */
final case class ValidationRecord(
    summary: MonthSummary,
    source: SourceObject,
    lookupSha256: String,
    quarantine: QuarantinePartition,
    runtime: RunContext,
    completedAt: Instant
) {
    require(quarantine.rows == summary.rows.rejected, "The quarantine does not hold every rejected row")
}

/** Validation summary of one month as JSON, format version 1 (interface I5, task M3.2).
  *
  * Input: a `ValidationRecord`, whose constructors already checked its counts.
  * Output: JSON with four-space indentation. Field names and their order are part of the published format.
  *   Coverage is made of integer counts, so a consumer computes the shares that it needs.
  *   Credentials are never recorded.
  * Failure: none.
  */
object MonthSummaryCodec {
    private val mapper = new ObjectMapper()

    /** Serializes a record with the fields and order of format version 1. */
    def toJson(record: ValidationRecord): Array[Byte] = {
        val summary = record.summary
        val root = mapper.createObjectNode().put("formatVersion", 1)
            .put("contractVersion", CleanedContract.Version).put("sourceMonth", summary.month.value)
        writeInputs(root, record)
        root.putObject("rows").put("read", summary.rows.read).put("accepted", summary.rows.accepted)
            .put("rejected", summary.rows.rejected)
        putCounts(root.putObject("flags"), summary.flags)
        val coverage = root.putArray("coverageByPaymentType")
        summary.coverage.foreach(group => writeCoverage(coverage.addObject(), group))
        writeQuarantine(root.putObject("quarantine"), record.quarantine)
        val runtime = record.runtime
        root.putObject("runtime").put("spark", runtime.versions.spark).put("scala", runtime.versions.scala)
            .put("java", runtime.versions.java).put("sparkMaster", runtime.master)
            .put("endpoint", runtime.endpoint)
        root.put("completedAt", record.completedAt.toString)
        val indenter = new DefaultIndenter("    ", "\n")
        val printer = new DefaultPrettyPrinter().withObjectIndenter(indenter).withArrayIndenter(indenter)
        mapper.writer(printer).writeValueAsBytes(root)
    }

    /** The raw object and the zone lookup that the result depends on. */
    private def writeInputs(root: ObjectNode, record: ValidationRecord): Unit = {
        root.putObject("source").put("key", record.source.key.value).put("bytes", record.source.bytes)
            .put("sha256", record.source.sha256).put("schemaVariant", record.summary.variant.name)
        root.putObject("reference").put("snapshotId", CleanedContract.LookupSnapshotId)
            .put("lookupKey", StorageLayout.zoneLookup.value).put("lookupSha256", record.lookupSha256)
    }

    /** One payment type among the accepted rows. A missing type is an explicit JSON null. */
    private def writeCoverage(node: ObjectNode, group: PaymentTypeCoverage): Unit = {
        node.put("paymentType", group.paymentType.map(Long.box).orNull).put("rows", group.rows)
        putCounts(node.putObject("nonNull"), group.nonNull)
        putCounts(node.putObject("matchedZones"), group.matchedZones)
    }

    /** The partition and the exact files it holds, so a reader can detect a later change. */
    private def writeQuarantine(node: ObjectNode, partition: QuarantinePartition): Unit = {
        node.put("partitionKey", partition.key.value).put("rows", partition.rows)
        val objects = node.putArray("objects")
        partition.objects.foreach(file =>
            objects.addObject().put("key", file.key.value).put("bytes", file.bytes)
        )
    }

    private def putCounts(node: ObjectNode, counts: Vector[(String, Long)]): Unit =
        counts.foreach { case (name, count) => node.put(name, count) }
}
