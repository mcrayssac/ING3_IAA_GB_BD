package nyctaxi.validation

import nyctaxi.contract.StorageLayout
import nyctaxi.shared.{Lake, StagedPartition}

/** Public datasets of a validated month (interface I5, tasks M3.2 and M3.3, read through interface I9).
  *
  * Input: an adjudicated month, inside `persisted`, and the number of rows that its summary gives each view.
  * Output: the rejected rows staged for `nyc_quarantine/`, and the accepted rows staged for `nyc_cleaned/`.
  *   The files have no `source_month` column, because the partition path `source_month=YYYY-MM/` carries it.
  * Failure: files that do not read back as their view throw, before any public file changes.
  */
object MonthOutputs {
    /** Stages the source columns of every rejected row with its rejection reasons. */
    def stageRejected(lake: Lake, month: AdjudicatedMonth, rows: Long): StagedPartition =
        StagedPartition.stage(
            lake,
            month.rejected.drop("source_month"),
            rows,
            StorageLayout.quarantineStaging(month.month),
            StorageLayout.quarantine(month.month)
        )

    /** Stages the published columns of every accepted row, identical rows included. */
    def stageAccepted(lake: Lake, month: AdjudicatedMonth, rows: Long): StagedPartition =
        StagedPartition.stage(
            lake,
            month.accepted.drop("source_month"),
            rows,
            StorageLayout.cleanedStaging(month.month),
            StorageLayout.cleaned(month.month)
        )
}
