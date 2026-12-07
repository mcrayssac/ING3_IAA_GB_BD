package nyctaxi.cli

import java.io.{ByteArrayOutputStream, IOException}
import java.nio.charset.StandardCharsets.UTF_8
import java.util.concurrent.atomic.AtomicBoolean
import nyctaxi.contract.{Month, StorageKey}
import nyctaxi.direct.DirectReport
import nyctaxi.shared.{ItemResult, StorageAccessFailure}
import org.scalatest.funsuite.AnyFunSuite
import sun.misc.Signal

/** Every launch path shares this parsing and exit-code mapping, so it is tested without a network. */
class RetrieveDirectSpec extends AnyFunSuite {
    private val secret = "cli-secret-value"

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
        RetrieveDirect.interruptOn(signal, running)
        Signal.raise(signal)
        running.join(2000)
        assert(interrupted.get() && !running.isAlive)
        // Only signals with a Java handler can be raised, so this proves the default is back.
        intercept[IllegalArgumentException](Signal.raise(signal))
    }

    test("help prints the usage and exits normally") {
        val out = new ByteArrayOutputStream()
        Console.withOut(out)(RetrieveDirect.main(Array("--help")))
        assert(out.toString(UTF_8).startsWith("Usage: retrieveDirect [months] | --help"))
    }

    test("a positional month list overrides TAXI_MONTHS and invalid arguments exit 2 without credentials") {
        val env = Map("TAXI_MONTHS" -> "2026-07", "S3_SECRET_KEY" -> secret)
        assert(RetrieveDirect.parse(Array.empty, Map.empty).months == Month.selected)
        assert(RetrieveDirect.parse(Array.empty, env).months == Vector(Month("2026-07")))
        assert(RetrieveDirect.parse(Array("2026-06,2026-05"), env).months ==
            Vector(Month("2026-06"), Month("2026-05")))
        val invalid = Vector(
            (Array("2026-05", "extra"), env),
            (Array("--refresh"), env),
            (Array("--help", "2026-05"), env),
            (Array("2026-05,2026-05"), env),
            (Array("2026-08"), env),
            (Array.empty[String], env + ("SPARK_MASTER" -> "spark://master")),
            (Array.empty[String], env + ("S3_ENDPOINT" -> s"http://$secret@localhost:9000"))
        )
        for ((args, values) <- invalid) {
            val (code, printed) =
                captured(RetrieveDirect.execute(() => RetrieveDirect.parse(args, values), _ => fail("ran")))
            assert(code == 2 && printed.startsWith("Configuration error:") && !printed.contains(secret))
        }
    }

    test("run outcomes map to exit codes 0, 1, and 130 with redacted messages") {
        val config = RetrieveDirect.parse(Array.empty, Map("S3_SECRET_KEY" -> secret))
        val passed = DirectReport(Vector(ItemResult("2026-05", true, "downloaded")), Some(StorageKey("r")))
        val failed = DirectReport(Vector(ItemResult("2026-05", false, "HTTP 404")), None)
        assert(captured(RetrieveDirect.execute(() => config, _ => passed)) ==
            ((0, "Summary: 1/1 months verified\n")))
        assert(captured(RetrieveDirect.execute(() => config, _ => failed))._1 == 1)
        val (denied, deniedText) =
            captured(RetrieveDirect.execute(() => config, _ => throw new StorageAccessFailure))
        assert(denied == 1 && deniedText.contains("Storage authentication or access denied"))
        val (leaked, leakedText) =
            captured(RetrieveDirect.execute(() => config, _ => throw new IOException(s"failed with $secret")))
        assert(leaked == 1 && leakedText.contains("[redacted]") && !leakedText.contains(secret))
        val (stopped, stoppedText) =
            captured(RetrieveDirect.execute(() => config, _ => throw new InterruptedException("stop")))
        // The command restores the interrupt flag. Clearing it keeps later tests on this thread unaffected.
        assert(stopped == 130 && stoppedText.contains("interrupted") && Thread.interrupted())
    }
}
