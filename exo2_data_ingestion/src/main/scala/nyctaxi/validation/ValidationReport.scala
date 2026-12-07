package nyctaxi.validation

import nyctaxi.contract.Month

/** Outcome of one requested month, with the details that a reader needs to act. */
final case class MonthResult(month: Month, status: String, message: String = "") {
    def success: Boolean = status == MonthResult.Ok
    override def toString: String = s"$month: $status $message".trim
}

object MonthResult {
    val Ok = "OK"

    /** A month-level rule of the contract failed, before any object changed. */
    val Blocked = "BLOCKED"
    val Failed = "FAILED"

    /** The month was running when the interruption arrived. */
    val Interrupted = "INTERRUPTED"

    /** The interruption arrived before this month, so this run changed nothing for it. */
    val NotStarted = "NOT STARTED"
}

/** Outcome of one run (task M3.2).
  *
  * Input: the result of every requested month, in the requested order, also after an interruption.
  * Output: whether the run succeeded or was interrupted, from which `cli` derives the exit status.
  * Failure: none.
  */
final case class ValidationReport(results: Vector[MonthResult]) {
    def success: Boolean = results.forall(_.success)

    /** True when the interruption left at least one month unfinished. */
    def interrupted: Boolean =
        results.exists(result => Set(MonthResult.Interrupted, MonthResult.NotStarted).contains(result.status))
}
