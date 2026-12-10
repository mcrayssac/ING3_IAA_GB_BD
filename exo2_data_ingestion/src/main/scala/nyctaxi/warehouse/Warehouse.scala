package nyctaxi.warehouse

import java.sql.Connection
import java.time.LocalDate
import nyctaxi.contract.Month
import nyctaxi.shared.Interrupts
import org.apache.spark.sql.{DataFrame, SaveMode, SparkSession}
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.types.StringType
import org.postgresql.Driver
import scala.util.Using

/** Destination of branch 2. The validation flow receives it, so that its tests can run without a database. */
trait Warehouse {
    /** Dates of the calendar dimension, read once per run before any month. Reading them also proves that the
      * warehouse answers and holds the fact table, before any object or row changes.
      */
    def calendar(): Set[LocalDate]

    /** Replaces every row of one source month by `trips`, then requires `expected` rows for that month.
      * Returns the number of rows that the warehouse holds for the month after the check.
      */
    def replaceMonth(month: Month, trips: DataFrame, expected: Long): Long
}

/** Trip rows of the PostgreSQL warehouse (interface I7, task M4.3).
  *
  * Input: validated connection settings, then for each month its fact rows and its number of accepted rows.
  * Output: the rows of the month in `dw.fact_trip`. The driver deletes the previous rows of the month, and
  *   the executors insert the new ones through Spark JDBC. No table is created, altered, dropped, or
  *   truncated, no dimension member is inserted, and PostgreSQL generates every `trip_id`.
  * Failure: SQL and Spark errors propagate. A failure after the deletion leaves the month empty or partial.
  *   The validation summary is withdrawn before this step and written after it, so the month then has no
  *   valid result until a replay succeeds.
  */
final class PostgresWarehouse(spark: SparkSession, settings: WarehouseSettings) extends Warehouse {
    private val facts = settings.table("fact_trip")
    private val days = settings.table("dim_date")
    private val timestamps = Vector("tpep_pickup_datetime", "tpep_dropoff_datetime")

    def calendar(): Set[LocalDate] = connected { connection =>
        // Selecting no row fails when the fact table is missing, without reading it.
        Using.resource(connection.createStatement())(_.execute(s"SELECT 1 FROM $facts WHERE false"))
        val dates = Using.resource(connection.createStatement()) { statement =>
            val rows = statement.executeQuery(s"SELECT full_date FROM $days")
            Iterator.continually(rows).takeWhile(_.next()).map(_.getObject(1, classOf[LocalDate])).toSet
        }
        require(dates.nonEmpty, s"$days is empty. Run exo3_sql_olap/insertion.sql first")
        dates
    }

    /** Steps: delete the rows of the month -> insert the new rows -> verify the month. */
    def replaceMonth(month: Month, trips: DataFrame, expected: Long): Long = {
        // LIMIT: only one run may write a month at a time, and no lock enforces it. Two runs of one month can
        // both delete before both insert, and the count below then fails at least one of them.
        // LIMIT: the deletion and the inserts are separate transactions, and each executor commits its own
        // partition. A failure between them leaves the month empty or partial until a replay.
        connected { connection =>
            Using.resource(connection.prepareStatement(s"DELETE FROM $facts WHERE source_month = ?")) {
                statement =>
                    statement.setString(1, month.value)
                    statement.executeUpdate()
            }
        }
        Interrupts.check("Warehouse load")
        insert(trips)
        Interrupts.check("Warehouse check")
        verify(month, expected)
    }

    /** Inserts the rows from the executors, one transaction per partition. */
    private def insert(trips: DataFrame): Unit =
        // Spark 4.2.0 binds TimestampNTZType through Timestamp.valueOf, which reads the wall clock in the
        // JVM time zone and moves a time inside a daylight-saving gap. ISO text, typed as timestamp by
        // PostgreSQL, crosses no time zone, whatever the zones of the driver, the executors, or the session.
        trips.withColumns(timestamps.map(name => name -> col(name).cast(StringType)).toMap)
            .write
            // LIMIT: Spark creates a missing table in Append mode. The calendar read and the deletion of this
            // month require the table, so only a table dropped since the deletion would be created again.
            // The check below then fails, because the created table has no trip_id column.
            .mode(SaveMode.Append)
            .format("jdbc")
            .options(Map(
                "url" -> settings.url,
                "dbtable" -> facts,
                "driver" -> classOf[Driver].getName,
                "user" -> settings.user,
                "password" -> settings.password,
                // A text parameter without a type takes the type of its column, here timestamp.
                "stringtype" -> "unspecified",
                // At most four connections insert at a time, one per core of the Compose cluster.
                "numPartitions" -> "4",
                "batchsize" -> "10000",
                "reWriteBatchedInserts" -> "true"
            ))
            .save()

    /** Requires the accepted rows exactly, and a date key on every pickup whose date the calendar holds. */
    private def verify(month: Month, expected: Long): Long = {
        val query = s"""SELECT count(trip_id), count(*) FILTER (
            |    WHERE pickup_date_key IS NULL AND tpep_pickup_datetime::date IN (SELECT full_date FROM $days)
            |) FROM $facts WHERE source_month = ?""".stripMargin
        val (rows, missingKeys) = connected { connection =>
            Using.resource(connection.prepareStatement(query)) { statement =>
                statement.setString(1, month.value)
                val result = statement.executeQuery()
                result.next()
                (result.getLong(1), result.getLong(2))
            }
        }
        // LIMIT: Spark runs a failed or lost task again. A task whose transaction committed before its
        // executor was lost inserts its partition twice. The count then exceeds the accepted rows, the month
        // fails, and a replay removes the duplicates.
        require(rows == expected, s"$facts holds $rows rows of $month instead of $expected")
        require(missingKeys == 0L, s"$facts holds $missingKeys rows of $month without their calendar key")
        rows
    }

    /** Runs `action` on a new connection of the driver, closed afterwards. The URL holds no credential. */
    private def connected[A](action: Connection => A): A =
        // LIMIT: no socket timeout is set, and a JDBC call ignores Ctrl-C. The run stops at the next step
        // after the call returns. A server that stops answering holds the run until a second Ctrl-C stops
        // the JVM.
        Using.resource(new Driver().connect(settings.url, settings.properties))(action)
}
