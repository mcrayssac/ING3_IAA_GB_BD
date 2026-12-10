package nyctaxi.validation

import nyctaxi.contract.{Month, StorageLayout}
import nyctaxi.shared.Lake

/** Publication receipts, which certify the cleaned partitions (interfaces I5 and I9, task M3.3).
  *
  * A reader may use a cleaned month only when both `summary.json` and `publication.json` exist, agree on
  * `contractVersion`, `source.sha256`, and `reference.lookupSha256`, and when `rows.accepted` of the summary
  * equals `cleaned.rows` of the receipt. The files stored in the partition must also be exactly the
  * `cleaned.objects` of the receipt, with the same keys and sizes, which detects two runs that wrote the
  * month at the same time. A run without `--publish-cleaned` writes a summary only, so a summary alone never
  * certifies a cleaned partition. The checks hold only when they run, so a reader reads exactly the listed
  * files, never the partition directory, and runs the checks again after reading.
  *
  * Input: the records of published months.
  * Output: one `publication.json` per month.
  * Failure: storage errors propagate.
  */
final class PublicationStore(lake: Lake) {
    /** Removes the previous receipt before the cleaned partition changes. */
    def withdrawReceipt(month: Month): Unit = lake.remove(Vector(StorageLayout.publicationReceipt(month)))

    /** Writes the receipt of a verified cleaned partition. */
    def writeReceipt(record: PublicationRecord): Unit = lake.write(
        StorageLayout.publicationReceipt(record.validation.summary.month),
        PublicationReceiptCodec.toJson(record)
    )
}
