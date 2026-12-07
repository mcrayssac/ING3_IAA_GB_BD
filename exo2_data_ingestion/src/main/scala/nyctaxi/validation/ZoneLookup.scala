package nyctaxi.validation

import java.nio.charset.StandardCharsets
import nyctaxi.contract.CleanedContract
import nyctaxi.shared.Digest

/** Month-level check of the taxi zone lookup (contract section "Inputs and Month-Level Blocks").
  *
  * Input: the bytes of `taxi_zone_lookup.csv`, so the checksum covers exactly what is parsed.
  * Output: the set of recognized `LocationID` values, 264 and 265 included.
  * Failure: another checksum, an unexpected header, an invalid identifier, or a repeated one throws
  *   `BlockedMonthException`.
  */
object ZoneLookup {
    /** Verifies the lookup, then returns its identifiers. Tests pass the checksum of their own bytes. */
    def locationIds(bytes: Array[Byte], expectedSha256: String = CleanedContract.LookupSha256): Set[Int] = {
        val actual = Digest.sha256(bytes)
        check(actual == expectedSha256, s"SHA-256 is $actual instead of $expectedSha256")
        val firstFields = leadingFields(new String(bytes, StandardCharsets.UTF_8))
        check(firstFields.headOption.contains("LocationID"), "the first column is not LocationID")
        val ids = firstFields.drop(1).map(text =>
            text.toIntOption.getOrElse(throw blocked(s"'$text' is not a LocationID"))
        )
        // Checked before building the set, which would hide a repeated key that a later join multiplies.
        val repeated = ids.diff(ids.distinct).distinct
        check(repeated.isEmpty, s"LocationID ${repeated.mkString(", ")} occurs more than once")
        ids.toSet
    }

    /** First field of every line, without its optional quotes. */
    private def leadingFields(csv: String): Vector[String] =
        // LIMIT: a line break inside a quoted field is not supported. The pinned lookup has none, and another
        // snapshot containing one would be blocked as an invalid LocationID.
        csv.linesIterator.map(_.takeWhile(_ != ',').stripPrefix("\"").stripSuffix("\"")).toVector

    private def check(valid: Boolean, problem: => String): Unit = if (!valid) throw blocked(problem)

    private def blocked(problem: String) = new BlockedMonthException(s"Zone lookup rejected: $problem")
}
