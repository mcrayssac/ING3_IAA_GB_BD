package nyctaxi.direct

import java.io.IOException
import java.nio.charset.StandardCharsets
import java.time.{Duration, Instant}
import nyctaxi.contract.{DecodedShape, Month, TripPin}
import nyctaxi.shared.{Digest, DownloadPolicy, Fixtures, HttpDownload, PublicationConflict, StorageFailures}
import org.scalatest.funsuite.AnyFunSuite
import scala.util.Using

/** The pin check runs while bytes stream, so every mismatch is raised before a commit could happen. */
class PinnedDownloadSpec extends AnyFunSuite {
    private val may = Month("2026-05")
    private val body = "pinned trip bytes".getBytes(StandardCharsets.UTF_8)
    private val pin = TripPin(body.length, Digest.sha256(body), DecodedShape("message schema {}", "{}", 1L))
    private val fast = DownloadPolicy(Duration.ofSeconds(1), Duration.ofSeconds(2), 1, 1L)

    /** Reads the whole payload as `ObjectPublisher` does. */
    private def consume(download: PinnedDownload): (Long, String) =
        Using.resource(download.payload.open())(input => Digest.stream(input, () => ()))

    test("a matching body records its final URL and completion time") {
        Fixtures.server { (exchange, _) =>
            if (exchange.getRequestURI.getPath == "/redirect") {
                exchange.getResponseHeaders.add("Location", "/file")
                exchange.sendResponseHeaders(302, -1)
            } else Fixtures.respond(exchange, 200, body)
        } { (base, _) =>
            Using.resource(new HttpDownload(fast)) { http =>
                val download = new PinnedDownload(http, may, base.resolve("redirect"), pin)
                assert(download.payload.bytes == pin.bytes && download.payload.sha256 == pin.sha256)
                assert(download.transfer.isEmpty && consume(download) == ((pin.bytes, pin.sha256)))
                val transfer = download.transfer.get
                assert(transfer.finalUrl == base.resolve("file").toString)
                Instant.parse(transfer.retrievedAt)
            }
        }
    }

    test("a short body is retryable while longer or same-length different bodies are permanent") {
        val changed = body.clone()
        changed(0) = (changed(0) ^ 1).toByte
        val cases = Vector(
            (body.take(5), classOf[IOException], true, "Incomplete TLC download"),
            (body ++ body, classOf[PublicationConflict], false, "exceed the pinned"),
            (changed, classOf[PublicationConflict], false, "differ from the pinned SHA-256")
        )
        for ((sent, failure, retryable, message) <- cases)
            Fixtures.server { (exchange, _) =>
                // Chunked responses have no Content-Length, so only the pin can detect the wrong length.
                exchange.sendResponseHeaders(200, 0L)
                exchange.getResponseBody.write(sent)
            } { (base, _) =>
                Using.resource(new HttpDownload(fast)) { http =>
                    val download = new PinnedDownload(http, may, base, pin)
                    val error = intercept[Exception](consume(download))
                    assert(error.getClass == failure && error.getMessage.contains(message))
                    assert(error.getMessage.contains("No object was created"))
                    assert(StorageFailures.retryable(error) == retryable && download.transfer.isEmpty)
                }
            }
    }
}
