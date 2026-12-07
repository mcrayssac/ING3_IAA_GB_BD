package nyctaxi.cli

import nyctaxi.validation.{ValidationConfig, ValidationReport, ValidationRunner}
import scala.util.control.NonFatal
import sun.misc.{Signal, SignalHandler}

/** Command entry point of the shared validation (interfaces I4 and I5, task M3.2).
  * The sbt task, `runMain`, and `spark-submit` all launch this main class.
  *
  * Input: `--help`, or an optional comma-separated month list, and the process environment.
  * Output: progress lines, then a report with every requested month and a total, also after an interruption.
  *   Exit status 0 when every month is valid.
  * Failure: exit 2 for invalid arguments or configuration, 1 for a blocked or failed month, 130 for
  *   interruption. Messages are redacted and never contain credentials.
  */
object Validate {
    val help: String = """Usage: validate [months] | --help
    |Alternative: runMain nyctaxi.cli.Validate [months] | --help
    |Validates raw months from RustFS against the cleaned data contract, version 1.
    |Replaces the quarantine partition of each month, then writes its validation summary.
    |Writes neither cleaned Parquet nor PostgreSQL rows, and never changes raw or reference objects.
    |Positional months override TAXI_MONTHS: a comma-separated subset of 2026-05,2026-06,2026-07.
    |Defaults: all three months, SPARK_MASTER=local[2]. spark://host:port is for spark-submit.
    |S3_ENDPOINT=http://localhost:9000, S3_BUCKET=nyc-taxi.
    |S3_ACCESS_KEY and S3_SECRET_KEY default to the documented development credentials.
    |Configuration comes from the process environment. .env is not loaded.
    |A month without a summary has no valid result. Run the command again for that month.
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

    /** Merges an optional positional month list into TAXI_MONTHS, then validates the configuration. */
    def parse(args: Array[String], env: Map[String, String]): ValidationConfig = {
        require(
            args.length <= 1 && !args.exists(_.startsWith("--")),
            "Use validate [months] or validate --help"
        )
        ValidationConfig.parse(env ++ Vector("TAXI_MONTHS").zip(args).toMap)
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
                Console.err.println("Validation failed: " + config.storage.redact(message))
                1
        }
    }
}
