package nyctaxi.shared

import java.io.InterruptedIOException
import java.nio.channels.ClosedByInterruptException

/** Cooperative cancellation, so Ctrl-C stops the run instead of failing one month and starting the next. */
object Interrupts {
    /** Stops the current step once the thread is interrupted, naming the interrupted activity. */
    def check(context: String): Unit =
        if (Thread.currentThread().isInterrupted) throw new InterruptedException(s"$context interrupted")

    /** True when the thread is interrupted, or when an interruption hides behind a storage or Spark error.
      * Timeouts extend `InterruptedIOException` too, so only its exact class counts.
      */
    def caused(error: Throwable): Boolean =
        Thread.currentThread().isInterrupted ||
            Iterator.iterate(error)(_.getCause).takeWhile(_ != null).take(20).exists {
                case _: InterruptedException | _: ClosedByInterruptException => true
                case io: InterruptedIOException => io.getClass == classOf[InterruptedIOException]
                case _ => false
            }
}
