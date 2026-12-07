package nyctaxi.shared

import java.io.{IOException, InterruptedIOException}
import java.net.SocketTimeoutException
import org.scalatest.funsuite.AnyFunSuite

class InterruptsSpec extends AnyFunSuite {
    test("an interruption is recognized behind other exceptions, and a timeout is not one") {
        assert(Interrupts.caused(new RuntimeException("Job aborted", new InterruptedException())))
        assert(Interrupts.caused(new IOException(new InterruptedIOException("Thread interrupted"))))
        assert(!Interrupts.caused(new IOException(new SocketTimeoutException("Read timed out"))))
        assert(!Interrupts.caused(new IOException("Connection reset")))
    }

    test("any error of an interrupted thread is an interruption") {
        Thread.currentThread().interrupt()
        assert(Interrupts.caused(new IOException("Connection reset")) && Thread.interrupted())
    }

    test("the check throws only on an interrupted thread") {
        Interrupts.check("Test")
        Thread.currentThread().interrupt()
        assert(intercept[InterruptedException](Interrupts.check("Test")).getMessage == "Test interrupted")
        assert(Thread.interrupted(), "The flag stays set until it is handled")
    }
}
