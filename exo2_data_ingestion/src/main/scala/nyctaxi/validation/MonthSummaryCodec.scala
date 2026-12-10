package nyctaxi.validation

import com.fasterxml.jackson.databind.node.ObjectNode
import java.time.Instant
import nyctaxi.contract.StorageKey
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
    /** Serializes a record with the fields and order of format version 1. */
    def toJson(record: ValidationRecord): Array[Byte] =
        MarkerJson.document(formatVersion = 1, record) { root =>
            val summary = record.summary
            root.putObject("rows").put("read", summary.rows.read).put("accepted", summary.rows.accepted)
                .put("rejected", summary.rows.rejected)
            putCounts(root.putObject("flags"), summary.flags)
            val coverage = root.putArray("coverageByPaymentType")
            summary.coverage.foreach(group => writeCoverage(coverage.addObject(), group))
            MarkerJson.writePartition(root.putObject("quarantine"), record.quarantine)
        }

    /** One payment type among the accepted rows. A missing type is an explicit JSON null. */
    private def writeCoverage(node: ObjectNode, group: PaymentTypeCoverage): Unit = {
        node.put("paymentType", group.paymentType.map(Long.box).orNull).put("rows", group.rows)
        putCounts(node.putObject("nonNull"), group.nonNull)
        putCounts(node.putObject("matchedZones"), group.matchedZones)
    }

    private def putCounts(node: ObjectNode, counts: Vector[(String, Long)]): Unit =
        counts.foreach { case (name, count) => node.put(name, count) }
}
