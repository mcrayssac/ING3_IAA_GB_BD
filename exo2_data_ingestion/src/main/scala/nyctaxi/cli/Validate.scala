package nyctaxi.cli

import nyctaxi.validation.{ValidationConfig, ValidationReport, ValidationRunner}
import nyctaxi.warehouse.WarehouseSettings
import scala.util.control.NonFatal
import sun.misc.{Signal, SignalHandler}

/** Command entry point of the shared validation (interfaces I4, I5, and I7, tasks M3.2, M3.3, and M4.3).
  * The sbt task, `runMain`, and `spark-submit` all launch this main class.
  *
  * Input: `--help`, or an optional comma-separated month list with `--publish-cleaned` and `--load-warehouse`
  *   in any order, and the process environment.
  * Output: progress lines, then a report with every requested month and a total, also after an interruption.
  *   Exit status 0 when every month is valid.
  * Failure: exit 2 for invalid arguments or configuration, 1 for a blocked or failed month, 130 for
  *   interruption. Messages are redacted and never contain credentials.
  */
object Validate {
    private val publishCleaned = "--publish-cleaned"
    private val loadWarehouse = "--load-warehouse"

    val help: String = """Usage: validate [months] | --help
    |       validate [months] --publish-cleaned
    |       validate [months] --load-warehouse
    |       validate [months] --publish-cleaned --load-warehouse
    |Alternative: runMain nyctaxi.cli.Validate with the same arguments
    |Validates raw months from RustFS against the cleaned data contract, version 1.
    |Replaces the quarantine partition of each month, then writes its validation summary.
    |--publish-cleaned, before or after the months, also replaces the cleaned Parquet partition of each month
    |and writes its publication receipt. Without it, nothing under nyc_cleaned/ changes.
    |--load-warehouse, before or after the months, also replaces the rows of each month in the fact_trip table
    |of PostgreSQL before the summary is written. Run exo3_sql_olap/creation.sql and insertion.sql first.
    |Without it, no PostgreSQL connection is opened and PG_PASSWORD is not read.
    |Never changes raw or reference objects, warehouse tables, or dimension members.
    |Positional months override TAXI_MONTHS: a comma-separated subset of 2026-05,2026-06,2026-07.
    |Defaults: all three months, SPARK_MASTER=local[2]. spark://host:port is for spark-submit.
    |S3_ENDPOINT=http://localhost:9000, S3_BUCKET=nyc-taxi.
    |S3_ACCESS_KEY and S3_SECRET_KEY default to the documented development credentials.
    |With --load-warehouse: PG_HOST=localhost, PG_PORT=5432, PG_DATABASE=nyc_taxi, PG_USER=nyc_taxi,
    |PG_SCHEMA=dw. PG_PASSWORD has no default and must be set.
    |Configuration comes from the process environment. .env is not loaded.
    |A month without a summary has no valid result. Run the command again for that month.
    |A cleaned month is usable only when its summary and its publication receipt exist and agree,
    |and when the receipt lists exactly the files stored in the cleaned partition.
    |A warehouse month is usable only when its summary is the same before and after the queries,
    |and when, in the same REPEATABLE READ snapshot as the queries, fact_trip holds as many rows of its
    |source_month as the summary accepted, and none without the key of a date that dim_date holds.
    |The first Ctrl-C stops the run, reports every requested month, and exits with status 130.
    |""".stripMargin

    /** JVM exits occur only here, keeping argument handling and execution testable. */
    def main(args: Array[String]): Unit = {
        if (args.toVector == Vector("--help")) { println(help); return }
        interruptOn(new Signal("INT"), Thread.currentThread())
        val code = execute(() => parse(args, sys.env))
        if (code != 0) System.exit(code)
    }

    /** Turns the first signal into an interrupt of `target`, so the run reports every month before exit 130.
      * The signal then reverts to its default, so a second Ctrl-C stops the JVM at once, without a report.
      * A signal ignored at launch, as for background jobs, stays ignored.
      */
    private[cli] def interruptOn(signal: Signal, target: Thread): Unit = {
        val handler: SignalHandler = _ => {
            Signal.handle(signal, SignalHandler.SIG_DFL)
            target.interrupt()
        }
        Signal.handle(signal, handler)
    }

    /** Reads the optional flags, merges an optional positional month list into TAXI_MONTHS, then validates
      * the configuration. The PG settings are read only with `--load-warehouse`.
      */
    def parse(args: Array[String], env: Map[String, String]): ValidationConfig = {
        val (flags, months) = args.partition(Set(publishCleaned, loadWarehouse))
        require(
            flags.distinct.length == flags.length && months.length <= 1 && !months.exists(_.startsWith("--")),
            s"Use validate [months] [$publishCleaned] [$loadWarehouse] or validate --help"
        )
        val config = ValidationConfig.parse(env ++ Vector("TAXI_MONTHS").zip(months).toMap)
        config.copy(
            publishCleaned = flags.contains(publishCleaned),
            warehouse = Option.when(flags.contains(loadWarehouse))(WarehouseSettings.parse(env))
        )
    }

    /** Maps every outcome to its exit status. Validation messages never echo supplied values. */
    def execute(
        configuration: () => ValidationConfig,
        run: ValidationConfig => ValidationReport = ValidationRunner.run
    ): Int = {
        val config = try configuration()
        catch {
            case NonFatal(error) => Console.err.println(s"Configuration error: ${error.getMessage}"); return 2
        }
        try {
            val report = run(config)
            println("Report:")
            report.results.foreach(println)
            println(s"Summary: ${report.results.count(_.success)}/${report.results.size} months validated")
            if (report.interrupted) 130 else if (report.success) 0 else 1
        } catch {
            case NonFatal(error) =>
                val message = Option(error.getMessage).getOrElse(error.getClass.getSimpleName)
                Console.err.println("Validation failed: " + config.redact(message))
                1
        }
    }
}
