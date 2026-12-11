package nyctaxi.warehouse

import java.time.LocalDate
import nyctaxi.contract.Month
import org.apache.spark.sql.{DataFrame, Row}
import scala.collection.mutable

/** A warehouse held in memory, so the validation flow runs without PostgreSQL. Hooks inject failures. */
final class MemoryWarehouse(dates: Set[LocalDate] = MemoryWarehouse.studyPeriod) extends Warehouse {
    /** Rows of each month, as the last complete replacement left them. */
    val loaded: mutable.Map[Month, Vector[Row]] = mutable.Map.empty

    /** Every call in order: `calendar`, or `replace` and the month. */
    val calls: mutable.ArrayBuffer[String] = mutable.ArrayBuffer.empty

    /** Thrown by `calendar`, as an unreachable or unprepared database would. */
    var unreachable: Option[Exception] = None

    /** Runs when a replacement starts, and can fail or interrupt it. */
    var onReplace: Month => Unit = _ => ()

    def calendar(): Set[LocalDate] = {
        calls += "calendar"
        unreachable.foreach(error => throw error)
        dates
    }

    def replaceMonth(month: Month, trips: DataFrame, expected: Long): Long = {
        calls += s"replace $month"
        loaded.remove(month)
        onReplace(month)
        require(trips.schema == FactTrip.schema, s"Unexpected fact schema ${trips.schema.simpleString}")
        val rows = trips.collect().toVector
        require(rows.size == expected, s"Received ${rows.size} rows of $month instead of $expected")
        loaded(month) = rows
        rows.size.toLong
    }
}

object MemoryWarehouse {
    /** The 92 days that `insertion.sql` puts in `dw.dim_date`. */
    val studyPeriod: Set[LocalDate] = (0 until 92).map(LocalDate.of(2026, 5, 1).plusDays(_)).toSet
}
