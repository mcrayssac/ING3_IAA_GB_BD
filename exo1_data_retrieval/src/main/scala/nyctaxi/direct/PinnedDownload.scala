package nyctaxi.direct

import java.io.{IOException, InputStream, InterruptedIOException}
import java.net.URI
import java.security.MessageDigest
import java.time.Instant
import java.util.HexFormat
import nyctaxi.contract.{Month, TripPin}
import nyctaxi.shared.{HttpDownload, Payload, PublicationConflict}

/** The final URL and completion time of one GET whose complete body matched the pin. */
final case class Transfer(finalUrl: String, retrievedAt: String)

/** TLC bytes of one month, streamed from a new GET for each attempt and checked against its pin (task M2.4).
  *
  * Input: the HTTP client, the month, its official source URL, and its pin.
  * Output: a `Payload` declaring the pinned size and SHA-256, and the last transfer that matched the pin.
  * Failure: a body that breaks off or ends short of the pin throws a retryable `IOException`. A longer
  *   body, or a body of the pinned size with another SHA-256, throws a permanent `PublicationConflict`.
  *   Both are raised while the conditional create is still open, so the write is aborted and no wrong
  *   bytes become visible.
  */
final class PinnedDownload(http: HttpDownload, month: Month, source: URI, pin: TripPin) {
    @volatile private var matched: Option[Transfer] = None

    /** Bytes `ObjectPublisher` streams into the conditional create. Each `open` starts a new GET. */
    val payload: Payload = Payload(pin.bytes, pin.sha256, () => open())

    /** The last GET of this instance whose complete body matched the pin, if any. */
    def transfer: Option[Transfer] = matched

    /** Starts one GET and wraps its body in the pin check. */
    private def open(): InputStream = {
        val download = http.open(source)
        new PinChecked(download.body, () => matched = Some(Transfer(download.finalUrl, Instant.now.toString)))
    }

    /** Hashes bytes as they are read and rejects the body at its first excess byte or at a wrong end. */
    private final class PinChecked(input: InputStream, onMatch: () => Unit) extends InputStream {
        private val digest = MessageDigest.getInstance("SHA-256")
        private var received = 0L
        // Computed once, because a stream may report its end more than once.
        private lazy val verdict: Option[Exception] = judge()

        override def read(): Int = {
            val value = transferred(input.read())
            if (value == -1) finish() else { digest.update(value.toByte); count(1) }
            value
        }

        override def read(buffer: Array[Byte], offset: Int, length: Int): Int = {
            val read = transferred(input.read(buffer, offset, length))
            if (read == -1) finish() else { digest.update(buffer, offset, read); count(read) }
            read
        }

        override def close(): Unit = input.close()

        /** Restates a transport failure with the month and progress. It stays a retryable `IOException`. */
        private def transferred(read: => Int): Int =
            try read
            catch {
                case error: IOException if !error.isInstanceOf[InterruptedIOException] =>
                    val root =
                        Iterator.iterate[Throwable](error)(_.getCause).takeWhile(_ != null).toVector.last
                    val reason = Option(root.getMessage).getOrElse(root.getClass.getSimpleName)
                    throw new IOException(incomplete + s" ($reason). No object was created.", error)
            }

        /** Progress against the pin, shared by both incomplete-download messages. */
        private def incomplete: String =
            s"Incomplete TLC download for $month: $received of ${pin.bytes} pinned bytes"

        /** Stops an oversized body early instead of buffering bytes that can never be committed. */
        private def count(bytes: Int): Unit = {
            received += bytes
            if (received > pin.bytes) throw new PublicationConflict(
                s"TLC bytes for $month exceed the pinned ${pin.bytes} bytes. No object was created."
            )
        }

        /** Raises the verdict at the end of the body, before `ObjectPublisher` can commit. */
        private def finish(): Unit = verdict.foreach(error => throw error)

        /** Compares the complete body with the pin, recording the transfer when it matches. */
        private def judge(): Option[Exception] =
            if (received < pin.bytes) Some(new IOException(incomplete + ". No object was created."))
            // LIMIT: pins are project observations. A month TLC republishes fails here until new pins ship.
            else if (HexFormat.of().formatHex(digest.digest()) != pin.sha256) Some(new PublicationConflict(
                s"Downloaded bytes for $month differ from the pinned SHA-256. No object was created."
            ))
            else { onMatch(); None }
    }
}
