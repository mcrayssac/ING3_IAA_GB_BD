package nyctaxi.validation

import nyctaxi.contract.{Month, StorageLayout}
import nyctaxi.shared.{Digest, Lake}
import scala.concurrent.{Await, Future}
import scala.concurrent.ExecutionContext.Implicits.global
import scala.concurrent.duration._
import scala.util.{Failure, Success, Try}

/** Published summaries, whose presence declares a month valid (interface I5, task M3.2).
  *
  * Input: the records of published months.
  * Output: one `summary.json` per month, and the state that an interruption left behind.
  * Failure: storage errors propagate, except in `describeInterrupted`, which reports an unknown state.
  */
final class SummaryStore(lake: Lake, patience: FiniteDuration = 5.seconds) {
    /** SHA-256 of the last summary this run tried to write, which tells it from an earlier one. */
    private var attempted: Option[String] = None

    /** Removes the previous summary before the partition changes, so it never describes other files. */
    def withdrawSummary(month: Month): Unit = lake.remove(Vector(StorageLayout.validationSummary(month)))

    /** Writes the summary that declares the month complete. */
    def writeSummary(record: ValidationRecord): Unit = {
        val json = MonthSummaryCodec.toJson(record)
        attempted = Some(Digest.sha256(json))
        lake.write(StorageLayout.validationSummary(record.summary.month), json)
    }

    /** Says whether an interrupted month still has a valid result. The answer comes from the lake, never from
      * the step that was running. A storage that does not answer in time must not delay the exit.
      */
    def describeInterrupted(month: Month): String = {
        val key = StorageLayout.validationSummary(month)
        Try(Await.result(Future(lake.read(key)(Digest.stream)), patience)) match {
            case Success(Some((_, sha256))) if attempted.contains(sha256) =>
                s"new result complete, summary $key"
            case Success(Some(_)) => s"previous result unchanged, summary $key"
            case Success(None) => "no summary, no valid result, replay the month"
            case Failure(_) => "state unknown, replay the month"
        }
    }
}
