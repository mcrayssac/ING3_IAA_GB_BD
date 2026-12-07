package nyctaxi.contract

/** Identity of the cleaned data contract implemented by this module (interface I5, task M3.1).
  * `docs/cleaned-data-contract.md` is the reference, and a change there comes first.
  */
object CleanedContract {
    val Version = 1

    /** Reference snapshot whose zone lookup decides which location keys are recognized. */
    val LookupSnapshotId = "20260919T204934Z"
    val LookupSha256 = "1a99e105092230f8620f301edcca7f80d3080642ff404d28ed957d3fa222c8ed"
}
