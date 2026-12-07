package nyctaxi.shared

import java.io.{FilterInputStream, IOException, InputStream}
import java.net.URI
import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.nio.file.{Files, Path, StandardOpenOption}
import java.time.{Duration, Instant}
import java.util.concurrent.{CompletableFuture, ExecutionException, TimeUnit, TimeoutException}

/** Test-injectable limits apply to each complete transfer, including the response body. */
final case class DownloadPolicy(
    connectTimeout: Duration = Duration.ofSeconds(30),
    attemptTimeout: Duration = Duration.ofMinutes(5),
    attempts: Int = 3,
    backoffMillis: Long = 1000L
)

/** A complete body staged in a disposable candidate file, with its final URL, size, and SHA-256. */
final case class StagedDownload(
    path: Path,
    finalUrl: String,
    retrievedAt: String,
    bytes: Long,
    sha256: String
)

/** An accepted, still unread HTTP 200 body. The caller owns `body` and must close it. */
final case class StreamedDownload(body: InputStream, finalUrl: String, contentLength: Option[Long])

object HttpDownload {
    /** A non-200 response. Storage operations share this classification through `StorageFailures`. */
    private[shared] final class HttpFailure(val status: Int) extends IOException(s"HTTP $status") {
        /** Throttling and server errors may succeed later. Every other status is permanent. */
        def transient: Boolean = status == 429 || status >= 500 && status <= 599
    }

    /** Turns a body that ends short of, or beyond, its announced Content-Length into an error. */
    private final class LengthChecked(input: InputStream, announced: Option[Long])
        extends FilterInputStream(input) {
        private var received = 0L

        override def read(): Int = {
            val value = super.read()
            counted(if (value == -1) -1 else 1)
            value
        }

        override def read(buffer: Array[Byte], offset: Int, length: Int): Int =
            counted(super.read(buffer, offset, length))

        override def skip(count: Long): Long = {
            val skipped = super.skip(count)
            received += skipped
            skipped
        }

        /** Counts delivered bytes and, at end of stream, rejects a length that differs from the header. */
        private def counted(count: Int): Int = {
            if (count > 0) received += count
            // Without a Content-Length, as with chunked transfer, the end of the stream is accepted.
            val expected = announced.getOrElse(received)
            if (count == -1 && expected != received)
                throw new IOException(s"Incomplete body: received $received bytes, Content-Length=$expected")
            count
        }
    }
}

/** HTTP retrieval of TLC sources with the JDK client (interfaces I1 and I2, tasks M2.2 and M2.4).
  *
  * Input: a source URI. Every request asks for identity encoding and follows normal redirects.
  * Output: `fetch` stages a complete body in a file. `open` returns an unread body without creating any file.
  * Failure: a non-200 status throws `HTTP <status>`, a compressed body throws before any byte is returned.
  *   `fetch` retries 429, 5xx, and transport failures and deletes rejected candidates.
  *   `open` makes one attempt, and its body fails with an `IOException` when it ends short of Content-Length.
  */
final class HttpDownload(policy: DownloadPolicy = DownloadPolicy()) extends AutoCloseable {
    import HttpDownload.{HttpFailure, LengthChecked}
    private val client = HttpClient.newBuilder().connectTimeout(policy.connectTimeout)
        .followRedirects(HttpClient.Redirect.NORMAL).build()

    private def retryable(error: Throwable): Boolean = error match {
        case http: HttpFailure => http.transient
        case _: IOException | _: TimeoutException => true
        case _ => false
    }

    /** The returned candidate belongs to the caller, which must promote or delete it. */
    def fetch(source: URI, directory: Path, filename: String): StagedDownload =
        Retry.run(policy.attempts, policy.backoffMillis, "Download", maxBackoffMillis = 30000L)(retryable)(
            transfer(source, directory, filename)
        )

    /** Opens one GET without retries and returns its body unread. Closing the body releases the connection.
      * The attempt deadline covers the response headers only. The caller bounds the body by closing it.
      */
    def open(source: URI): StreamedDownload = {
        // Discard error bodies, so only an accepted body ever reaches the caller.
        val handler: HttpResponse.BodyHandler[InputStream] = info =>
            if (info.statusCode() == 200) HttpResponse.BodySubscribers.ofInputStream()
            else HttpResponse.BodySubscribers.replacing(InputStream.nullInputStream())
        val response = await(client.sendAsync(request(source), handler))
        var accepted = false
        try {
            accept(response)
            val header = response.headers().firstValueAsLong("Content-Length")
            val announced = if (header.isPresent) Some(header.getAsLong) else None
            val body = new LengthChecked(response.body(), announced)
            val result = StreamedDownload(body, response.uri().toString, announced)
            accepted = true
            result
        } finally if (!accepted) response.body().close()
    }

    /** One complete transfer into a fresh candidate, deleted unless the transfer is accepted. */
    private def transfer(source: URI, directory: Path, filename: String): StagedDownload = {
        val candidate = Files.createTempFile(directory, filename + ".", ".part")
        var keep = false
        try {
            // Discard error bodies rather than saving an HTML error as a Parquet candidate.
            val handler: HttpResponse.BodyHandler[Path] = info =>
                if (info.statusCode() == 200)
                    HttpResponse.BodySubscribers.ofFile(
                        candidate,
                        StandardOpenOption.WRITE,
                        StandardOpenOption.TRUNCATE_EXISTING
                    )
                else HttpResponse.BodySubscribers.replacing(candidate)
            // ofFile completes only after the body. This deadline also catches a stalled body.
            val response = await(client.sendAsync(request(source), handler))
            accept(response)
            val size = Files.size(candidate)
            val expected = response.headers().firstValueAsLong("Content-Length")
            if (size == 0 || expected.isPresent && expected.getAsLong != size)
                throw new IOException(s"Incomplete body: received $size bytes, Content-Length=$expected")
            val result = StagedDownload(
                candidate,
                response.uri().toString,
                Instant.now().toString,
                size,
                Digest.sha256(candidate)
            )
            keep = true
            result
        } finally {
            if (!keep) Files.deleteIfExists(candidate)
        }
    }

    /** A GET asking for the original bytes, so sizes and checksums describe the published file. */
    private def request(source: URI): HttpRequest =
        HttpRequest.newBuilder(source).timeout(policy.attemptTimeout)
            .header("Accept-Encoding", "identity").header("User-Agent", "nyc-taxi-retrieval/0.1")
            .GET().build()

    /** Waits for a response within the attempt deadline, cancelling it on timeout or interruption. */
    private def await[A](pending: CompletableFuture[HttpResponse[A]]): HttpResponse[A] =
        try pending.get(policy.attemptTimeout.toMillis, TimeUnit.MILLISECONDS)
        catch {
            case interrupted: InterruptedException => pending.cancel(true); throw interrupted
            case timeout: TimeoutException => pending.cancel(true); throw timeout
            case error: ExecutionException => throw error.getCause
        }

    /** Accepts only HTTP 200 with identity encoding. A failed status keeps its retry classification. */
    private def accept(response: HttpResponse[_]): Unit = {
        if (response.statusCode() != 200) throw new HttpFailure(response.statusCode())
        val encoding = response.headers().firstValue("Content-Encoding").orElse("identity")
        if (!encoding.equalsIgnoreCase("identity"))
            throw new IOException(s"Unexpected Content-Encoding: $encoding")
    }

    override def close(): Unit = client.close()
}
