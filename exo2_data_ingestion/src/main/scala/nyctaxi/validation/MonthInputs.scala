package nyctaxi.validation

import nyctaxi.contract.{Month, StorageLayout}
import nyctaxi.shared.{Digest, Interrupts, Lake}
import scala.util.{Failure, Success, Try}

/** Objects that a validation run depends on (interfaces I4 and I11, task M3.2).
  *
  * Input: the raw months and the zone lookup of the pinned snapshot, with its expected SHA-256.
  * Output: the known zones, and the identity of each raw object.
  * Failure: a missing object or a refused lookup is a `BlockedMonthException`. No object is ever changed.
  */
final class MonthInputs(lake: Lake, lookupSha256: String) {
    /** Reads and verifies the zone lookup once per run. A failure is kept, because it ends every month. */
    def readZoneLookup(): Try[Set[Int]] =
        try {
            val key = StorageLayout.zoneLookup
            val bytes = lake.read(key)(_.readAllBytes())
                .getOrElse(throw new BlockedMonthException(s"Zone lookup rejected: missing $key"))
            Success(ZoneLookup.locationIds(bytes, lookupSha256))
        } catch {
            case error: Exception =>
                // No month is running yet, so an interruption only has to stay pending.
                if (Interrupts.caused(error)) Thread.currentThread().interrupt()
                Failure(error)
        }

    /** Measures the exact raw object of a month, which must exist. `data/raw/` is never read. */
    def identifySource(month: Month): SourceObject = {
        val key = StorageLayout.rawTrip(month)
        // LIMIT: the checksum is recorded, not compared with the exo1 trip pins, which live in the other
        // module. Interface I3 guarantees that an accepted raw object never changes, so this read and the
        // Spark read see the same bytes.
        val (bytes, sha256) = lake.read(key)(Digest.stream)
            .getOrElse(throw new BlockedMonthException(s"Missing raw object $key"))
        SourceObject(key, bytes, sha256)
    }
}
