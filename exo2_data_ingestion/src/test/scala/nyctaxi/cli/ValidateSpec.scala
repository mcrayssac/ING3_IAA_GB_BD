package nyctaxi.cli

import java.io.{ByteArrayOutputStream, IOException}
import java.nio.charset.StandardCharsets.UTF_8
import java.util.concurrent.atomic.AtomicBoolean
import nyctaxi.contract.Month
import nyctaxi.validation.{MonthResult, ValidationReport}
import org.scalatest.funsuite.AnyFunSuite
import sun.misc.Signal

/** Every launch path shares this parsing and exit-code mapping, so it is tested without storage. */
class ValidateSpec extends AnyFunSuite {
    private val secret = "cli-secret-value"
    private val password = "cli-password-value"
    private val may = Month("2026-05")
    private val june = Month("2026-06")

    /** Runs an action and returns its exit status with everything it printed. */
    private def captured(action: => Int): (Int, String) = {
        val out = new ByteArrayOutputStream()
        val code = Console.withOut(out)(Console.withErr(out)(action))
        (code, out.toString(UTF_8))
    }

    test("the first signal interrupts the run thread, then the signal reverts to its default") {
        // WINCH stands in for INT: its default is to ignore, so raising it cannot stop the test JVM.
        val signal = new Signal("WINCH")
        val interrupted = new AtomicBoolean(false)
        val running = new Thread(() =>
            try Thread.sleep(5000)
            catch { case _: InterruptedException => interrupted.set(true) }
        )
        running.start()
        Validate.interruptOn(signal, running)
        Signal.raise(signal)
        running.join(2000)
        assert(interrupted.get() && !running.isAlive)
        // Only signals with a Java handler can be raised, so this proves the default is back.
        intercept[IllegalArgumentException](Signal.raise(signal))
    }

    test("help prints the usage and exits normally") {
        val out = new ByteArrayOutputStream()
        Console.withOut(out)(Validate.main(Array("--help")))
        assert(out.toString(UTF_8).startsWith("Usage: validate [months] | --help"))
        assert(out.toString(UTF_8).contains("validate [months] --publish-cleaned"))
        assert(out.toString(UTF_8).contains("validate [months] --publish-cleaned --load-warehouse"))
        assert(out.toString(UTF_8).contains("PG_PASSWORD has no default and must be set"))
    }

    test("a positional month list overrides TAXI_MONTHS") {
        val env = Map("TAXI_MONTHS" -> "2026-07")
        assert(Validate.parse(Array.empty, Map.empty).months == Month.selected)
        assert(Validate.parse(Array.empty, env).months == Vector(Month("2026-07")))
        assert(Validate.parse(Array("2026-06,2026-05"), env).months == Vector(june, may))
    }

    test("--publish-cleaned is off by default and combines with the month list in either order") {
        val flag = "--publish-cleaned"
        val env = Map("TAXI_MONTHS" -> "2026-07")
        def parsed(args: String*) = {
            val config = Validate.parse(args.toArray, env)
            (config.publishCleaned, config.months.map(_.value))
        }
        assert(parsed() == ((false, Vector("2026-07"))))
        assert(parsed("2026-06") == ((false, Vector("2026-06"))))
        assert(parsed(flag) == ((true, Vector("2026-07"))))
        assert(parsed("2026-06,2026-05", flag) == ((true, Vector("2026-06", "2026-05"))))
        assert(parsed(flag, "2026-06,2026-05") == ((true, Vector("2026-06", "2026-05"))))
    }

    test("--load-warehouse is off by default and combines with the other flag and the months in any order") {
        val flag = "--load-warehouse"
        val env = Map("TAXI_MONTHS" -> "2026-07", "PG_PASSWORD" -> password)
        def parsed(args: String*) = {
            val config = Validate.parse(args.toArray, env)
            (config.publishCleaned, config.loadWarehouse, config.months.map(_.value))
        }
        assert(parsed() == ((false, false, Vector("2026-07"))))
        assert(parsed("--publish-cleaned") == ((true, false, Vector("2026-07"))))
        assert(parsed(flag) == ((false, true, Vector("2026-07"))))
        assert(parsed("2026-06", flag) == ((false, true, Vector("2026-06"))))
        val orders = Vector(
            Seq(flag, "--publish-cleaned", "2026-06"),
            Seq("--publish-cleaned", "2026-06", flag),
            Seq("2026-06", flag, "--publish-cleaned")
        )
        for (args <- orders) assert(parsed(args: _*) == ((true, true, Vector("2026-06"))))
        assert(Validate.parse(Array(flag), env).warehouse.map(_.url).contains(
            "jdbc:postgresql://localhost:5432/nyc_taxi"
        ))
    }

    test("the PG settings, PG_PASSWORD included, are read only with --load-warehouse") {
        val invalid = Map("PG_PORT" -> "0", "PG_SCHEMA" -> s"dw;$password")
        assert(Validate.parse(Array.empty, invalid).warehouse.isEmpty)
        assert(Validate.parse(Array("--publish-cleaned"), Map.empty).warehouse.isEmpty)
        val error = intercept[IllegalArgumentException](Validate.parse(Array("--load-warehouse"), Map.empty))
        assert(error.getMessage.endsWith("PG_PASSWORD must be set. The command does not load .env"))
    }

    test("invalid arguments and settings exit 2 before any run, without credentials") {
        val env = Map("S3_SECRET_KEY" -> secret)
        val pg = env + ("PG_PASSWORD" -> password)
        val invalid = Vector(
            (Array("2026-05", "2026-06"), env),
            (Array("--refresh"), env),
            (Array("--publish-cleaned", "--refresh"), env),
            (Array("--publish-cleaned", "--help"), env),
            (Array("--publish-cleaned", "--publish-cleaned"), env),
            (Array("2026-05", "--publish-cleaned", "2026-06"), env),
            (Array("2026-08"), env),
            (Array.empty[String], env + ("SPARK_MASTER" -> "yarn")),
            (Array.empty[String], env + ("S3_ENDPOINT" -> s"http://$secret@localhost:9000")),
            (Array("--load-warehouse", "--load-warehouse"), pg),
            (Array("--load-warehouse", "--help"), pg),
            (Array("--load-warehouse"), env),
            (Array("--load-warehouse"), env + ("PG_PASSWORD" -> " ")),
            (Array("--load-warehouse"), pg + ("PG_SCHEMA" -> s"dw;$password")),
            (Array("--load-warehouse"), pg + ("PG_DATABASE" -> s"nyc_taxi?password=$password")),
            (Array("--load-warehouse"), pg + ("PG_HOST" -> s"$password@localhost"))
        )
        for ((args, values) <- invalid) {
            val (code, printed) =
                captured(Validate.execute(() => Validate.parse(args, values), _ => fail("ran")))
            assert(code == 2 && printed.startsWith("Configuration error:"))
            assert(!printed.contains(secret) && !printed.contains(password))
        }
    }

    /** Prints a report of the given results and returns the exit status with the printed text. */
    private def reported(results: MonthResult*): (Int, String) = {
        val config = Validate.parse(Array.empty, Map.empty)
        captured(Validate.execute(() => config, _ => ValidationReport(results.toVector)))
    }

    private val valid = MonthResult(may, "OK", "read 3, accepted 2, rejected 1, summary s")
    private val okLine = "2026-05: OK read 3, accepted 2, rejected 1, summary s\n"

    test("a report prints one line per month and exits 0 only when every month is valid") {
        assert(reported(valid) == ((0, s"Report:\n${okLine}Summary: 1/1 months validated\n")))
        val blockedLine = "2026-06: BLOCKED Missing raw object k\n"
        assert(reported(valid, MonthResult(june, "BLOCKED", "Missing raw object k")) ==
            ((1, s"Report:\n$okLine${blockedLine}Summary: 1/2 months validated\n")))
    }

    test("an interrupted run prints every requested month and the total, then exits 130") {
        val interrupted = MonthResult(june, "INTERRUPTED", "previous result unchanged, summary s")
        val notStarted = MonthResult(Month("2026-07"), "NOT STARTED")
        assert(reported(valid, interrupted, notStarted) ==
            ((
                130,
                s"Report:\n${okLine}2026-06: INTERRUPTED previous result unchanged, summary s\n" +
                    "2026-07: NOT STARTED\nSummary: 1/3 months validated\n"
            )))
        // A failed month does not hide the interruption, and a finished run keeps its own status.
        assert(reported(MonthResult(may, "FAILED", "Injected"), notStarted)._1 == 130)
        assert(reported(MonthResult(may, "FAILED", "Injected"))._1 == 1)
    }

    test("a run that cannot start exits 1 with a redacted message") {
        val config = Validate.parse(Array.empty, Map("S3_SECRET_KEY" -> secret))
        val (failed, text) =
            captured(Validate.execute(() => config, _ => throw new IOException(s"failed with $secret")))
        assert(failed == 1 && text == "Validation failed: failed with [redacted]\n")
        val credentials = Map("S3_SECRET_KEY" -> secret, "PG_PASSWORD" -> password)
        val loading = Validate.parse(Array("--load-warehouse"), credentials)
        val error = new IOException(s"failed with $secret and $password")
        val (stopped, message) = captured(Validate.execute(() => loading, _ => throw error))
        assert(stopped == 1 && message == "Validation failed: failed with [redacted] and [redacted]\n")
    }
}
