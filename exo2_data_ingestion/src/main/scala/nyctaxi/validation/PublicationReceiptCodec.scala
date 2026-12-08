package nyctaxi.validation

import nyctaxi.shared.VerifiedPartition

/** Everything the publication receipt of one month records. It extends the record behind the summary of the
  * same run, so the two documents cannot disagree on the source, the lookup, or the accepted rows.
  */
final case class PublicationRecord(validation: ValidationRecord, cleaned: VerifiedPartition) {
    require(
        cleaned.rows == validation.summary.rows.accepted,
        "The cleaned partition does not hold every accepted row"
    )
}

/** Publication receipt of one cleaned month as JSON, format version 1 (interface I5, task M3.3).
  *
  * Input: a `PublicationRecord`, whose constructor already checked its counts.
  * Output: JSON with four-space indentation. Field names and their order are part of the published format.
  * Failure: none.
  */
object PublicationReceiptCodec {
    /** Serializes a record with the fields and order of format version 1. */
    def toJson(record: PublicationRecord): Array[Byte] =
        MarkerJson.document(formatVersion = 1, record.validation) { root =>
            root.putObject("rows").put("accepted", record.validation.summary.rows.accepted)
            MarkerJson.writePartition(root.putObject("cleaned"), record.cleaned)
        }
}
