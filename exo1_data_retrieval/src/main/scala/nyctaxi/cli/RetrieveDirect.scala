package nyctaxi.cli

import nyctaxi.direct.{DirectConfig, DirectReport, DirectRunner}
import scala.util.control.NonFatal
import sun.misc.{Signal, SignalHandler}

/** Command entry point of the direct TLC to RustFS retrieval (interfaces I1 and I3, task M2.4).
  * The sbt task, `runMain`, and `spark-submit` all launch this main class.
  *
  * Input: `--help`, or an optional comma-separated month list, and the process environment.
  * Output: per-month lines, a summary, and exit status 0 when every month and the receipt are verified.
  * Failure: exit 2 for invalid arguments or configuration, 1 for a failed or denied run, 130 for
  *   interruption. Messages are redacted and never contain credentials.
  */
object RetrieveDirect {
    val help: String = """Usage: retrieveDirect [months] | --help
    |Alternative: runMain nyctaxi.cli.RetrieveDirect [months] | --help
    |Streams TLC trip files straight into RustFS. No data/raw, sidecar, or lock is used.
    |Positional months override TAXI_MONTHS: a comma-separated subset of 2026-05,2026-06,2026-07.
    |Defaults: all three months, SPARK_MASTER=local[2]. spark://host:port requires spark-submit.
    |S3_ENDPOINT=http://localhost:9000, S3_BUCKET=nyc-taxi.
    |S3_ACCESS_KEY and S3_SECRET_KEY default to the documented development credentials.
    |Configuration comes from the process environment. .env is not loaded.
    |Existing objects are checked against the pinned size, SHA-256, and decoding, and reused without any
    |TLC request. Downloads must match the pins before commit. Conflicting objects are never overwritten.
    |Reference files are not handled. Use upload for the reference snapshot.
    |""".stripMargin

    /** JVM exits occur only here, keeping argument handling and execution testable. */
    def main(args: Array[String]): Unit = {
        if (args.toVector == Vector("--help")) { println(help); return }
        interruptOn(new Signal("INT"), Thread.currentThread())
        val code = execute(() => parse(args, sys.env))
        if (code != 0) System.exit(code)
    }

    /** Turns the first signal into an interrupt of `target`, so an open upload is aborted before exit 130
      * instead of leaving a pending multipart upload. The signal then reverts to its default, so a second
      * Ctrl-C stops the JVM at once. A signal ignored at launch, as for background jobs, stays ignored.
      */
    private[cli] def interruptOn(signal: Signal, target: Thread): Unit = {
        val handler: SignalHandler = _ => {
            Signal.handle(signal, SignalHandler.SIG_DFL)
            target.interrupt()
        }
        Signal.handle(signal, handler)
    }

    /** Merges an optional positional month list into TAXI_MONTHS, then validates the configuration. */
    def parse(args: Array[String], env: Map[String, String]): DirectConfig = {
        require(
            args.length <= 1 && !args.exists(_.startsWith("--")),
            "Use retrieveDirect [months] or retrieveDirect --help"
        )
        DirectConfig.parse(env ++ Vector("TAXI_MONTHS").zip(args).toMap)
    }

    /** Maps every outcome to its exit status. Validation messages never echo supplied values. */
    def execute(
        configuration: () => DirectConfig,
        run: DirectConfig => DirectReport = DirectRunner.run
    ): Int = {
        val config = try configuration()
        catch {
            case NonFatal(error) => Console.err.println(s"Configuration error: ${error.getMessage}"); return 2
        }
        try {
            val report = run(config)
            println(s"Summary: ${report.results.count(_.success)}/${report.results.size} months verified")
            if (report.success) 0 else 1
        } catch {
            case _: InterruptedException =>
                Thread.currentThread().interrupt()
                Console.err.println("Direct retrieval interrupted")
                130
            case NonFatal(error) =>
                val message = Option(error.getMessage).getOrElse(error.getClass.getSimpleName)
                Console.err.println("Direct retrieval failed: " + config.redact(message))
                1
        }
    }
}
