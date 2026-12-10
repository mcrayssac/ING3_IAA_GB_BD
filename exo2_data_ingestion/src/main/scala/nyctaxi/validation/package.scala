package nyctaxi

import nyctaxi.shared.VerifiedPartition

/** Shared validation of raw months, with the publication of its outputs (tasks M3.2 and M3.3). */
package object validation {
    /** The verified partition that a validation summary describes under `quarantine`. */
    type QuarantinePartition = VerifiedPartition
    val QuarantinePartition: VerifiedPartition.type = VerifiedPartition
}
