package nyctaxi.direct

import com.fasterxml.jackson.databind.ObjectMapper
import com.sun.net.httpserver.HttpExchange
import java.net.URI
import java.time.Duration
import java.util.concurrent.{CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.AtomicReference
import nyctaxi.contract.{Month, StorageKey, StorageLayout, TripPin}
import nyctaxi.shared.{
    Digest, DisposableBucket, DownloadPolicy, Fixtures, HttpDownload, ObjectPublisher, Payload,
    RemoteVerifier,
    S3aObjectStore, SparkRemoteVerifier, StorageFixtures, StorageOperations, StoragePolicy, StorageSettings,
    Verification
}
import org.scalatest.{BeforeAndAfterAll, DoNotDiscover}
import org.scalatest.funsuite.AnyFunSuite
import software.amazon.awssdk.services.s3.S3Client
import software.amazon.awssdk.services.s3.model.{
    GetObjectRequest, HeadObjectRequest, ListMultipartUploadsRequest, ListObjectsV2Request
}
import scala.jdk.CollectionConverters._
import scala.util.Using

/** Direct retrieval against the running RustFS with a local HTTP server standing in for TLC.
  * Explicit testOnly invocation is required. Every object belongs to a unique disposable bucket.
  */
@DoNotDiscover
class DirectIntegrationSpec extends AnyFunSuite with BeforeAndAfterAll {
    private val mapper = new ObjectMapper()
    private val (may, june, july) = (Month("2026-05"), Month("2026-06"), Month("2026-07"))
    private val policy = StoragePolicy(Duration.ofSeconds(5), Duration.ofSeconds(60), 3, 10L)
    private val http = DownloadPolicy(Duration.ofSeconds(5), Duration.ofSeconds(20), 1, 1L)
    private val partSize = 8L * 1024 * 1024
    private var small: (Array[Byte], Verification) = _
    private var large: (Array[Byte], Verification) = _

    override def beforeAll(): Unit = {
        super.beforeAll()
        small = StorageFixtures.parquet()
        large = StorageFixtures.parquet(600000L)
        // May must span more than one memory-buffered part so its upload is multipart.
        assert(large._1.length > partSize + 1024 * 1024)
    }

    /** May is the multipart payload. June and July share the small payload. */
    private def payload(month: Month): (Array[Byte], Verification) = if (month == may) large else small
    private def pin(month: Month): TripPin =
        TripPin(payload(month)._1.length, Digest.sha256(payload(month)._1), payload(month)._2.shape)
    private def requested(exchange: HttpExchange): Month =
        Month(exchange.getRequestURI.getPath.stripPrefix("/"))
    private def serve(exchange: HttpExchange): Unit =
        Fixtures.respond(exchange, 200, payload(requested(exchange))._1)
    private def raw(month: Month): String = StorageLayout.rawTrip(month).value

    /** Decodes without Spark, for tests whose subject is not decoding. */
    private val pinnedDecoder: RemoteVerifier = new RemoteVerifier {
        override def verify(key: StorageKey): Verification =
            payload(Month.selected.find(month => key.value == raw(month)).get)._2
    }

    /** One production-like run: memory-buffered S3A and, unless replaced, real Spark decoding. */
    private def run(
        settings: StorageSettings,
        base: URI,
        months: Vector[Month] = Month.selected,
        decoder: => RemoteVerifier = null
    ): DirectReport = Using.resources(
        new S3aObjectStore(settings, policy, memoryBuffered = true),
        Option(decoder).getOrElse(new SparkRemoteVerifier("local[2]", settings, policy)),
        new HttpDownload(http)
    ) { (store, verifier, client) =>
        val log = (line: String) => println(s"[direct ${Thread.currentThread().getName}] $line")
        new DirectRunner(store, verifier, client, pin, month => base.resolve(month.value), policy, log)
            .run(DirectConfig(months, "local[2]", settings))
    }

    private def bytes(client: S3Client, settings: StorageSettings, key: String): Array[Byte] = {
        val request = GetObjectRequest.builder().bucket(settings.bucket).key(key).build()
        client.getObjectAsBytes(request).asByteArray()
    }

    private def head(client: S3Client, settings: StorageSettings, month: Month): (Long, String, String) = {
        val response =
            client.headObject(HeadObjectRequest.builder().bucket(settings.bucket).key(raw(month)).build())
        (response.contentLength(), response.eTag(), response.lastModified().toString)
    }

    private def keys(client: S3Client, settings: StorageSettings, prefix: String): Vector[String] = {
        val request = ListObjectsV2Request.builder().bucket(settings.bucket).prefix(prefix).build()
        client.listObjectsV2Paginator(request).contents().asScala.map(_.key()).toVector.sorted
    }

    private def noPendingUploads(client: S3Client, settings: StorageSettings): Boolean =
        client.listMultipartUploads(ListMultipartUploadsRequest.builder().bucket(settings.bucket).build())
            .uploads().isEmpty

    private val directRuns = "nyc_metadata/tlc/direct-runs/"

    test("A: HTTP to RustFS by memory-buffered multipart upload, remote SHA-256, Spark decoding, receipt") {
        DisposableBucket("m24-test-") { (settings, client) =>
            Fixtures.server((exchange, _) => serve(exchange)) { (base, requests) =>
                val report = run(settings, base)
                assert(report.success && requests.get() == 3)
                assert(report.results.forall(_.message.startsWith("downloaded, remote SHA-256 verified")))
                Month.selected.foreach(month =>
                    assert(bytes(client, settings, raw(month)).sameElements(payload(month)._1))
                )
                // S3 multipart ETags end with "-<parts>". Single PUTs have no suffix.
                assert(head(client, settings, may)._2.matches("\"?[0-9a-f]+-[2-9]\"?"))
                assert(!head(client, settings, june)._2.contains("-") && noPendingUploads(client, settings))
                assert(keys(client, settings, directRuns) == Vector(report.receipt.get.value))
                val receipt = mapper.readTree(bytes(client, settings, report.receipt.get.value))
                val entries = receipt.path("objects").elements().asScala.toVector
                for ((entry, month) <- entries.zip(Month.selected)) {
                    assert(entry.path("action").asText() == "downloaded")
                    assert(entry.path("source").path("finalUrl").asText() ==
                        base.resolve(month.value).toString)
                    assert(entry.path("verification").path("rowCount").asLong() == payload(month)._2.rowCount)
                }
                println(s"[direct] May ETag ${head(client, settings, may)._2}, ${large._1.length} bytes")
            }
        }
    }

    test("B: a rerun with the HTTP server stopped reuses unchanged objects and adds one receipt") {
        DisposableBucket("m24-test-") { (settings, client) =>
            val months = Vector(june, july)
            val first =
                Fixtures.server((exchange, _) => serve(exchange))((base, _) => run(settings, base, months))
            val before = months.map(month => head(client, settings, month))
            // The server is stopped once its block returns, so any request would now fail to connect.
            val stopped = Fixtures.server((exchange, _) => serve(exchange))((base, _) => base)
            val second = run(settings, stopped, months)
            assert(first.success && second.success && second.results.forall(_.message.startsWith("reused")))
            assert(months.map(month => head(client, settings, month)) == before)
            assert(keys(client, settings, directRuns).size == 2)
        }
    }

    test("C: two runs racing on an empty bucket create each key once and never replace it") {
        DisposableBucket("m24-test-") { (settings, client) =>
            val arrivals = Month.selected.map(month => month -> new CountDownLatch(2)).toMap
            Fixtures.server { (exchange, _) =>
                // Hold each month's GETs until both runs have found the key absent and opened their creates.
                val month = requested(exchange)
                arrivals(month).countDown()
                arrivals(month).await(20, TimeUnit.SECONDS)
                serve(exchange)
            } { (base, _) =>
                val start = new CountDownLatch(1)
                val outcomes = Vector.fill(2)(new AtomicReference[Either[Throwable, DirectReport]]())
                val threads = outcomes.zipWithIndex.map { case (outcome, index) =>
                    new Thread(
                        () => {
                            start.await()
                            outcome.set(
                                try Right(run(settings, base, decoder = pinnedDecoder))
                                catch { case error: Throwable => Left(error) }
                            )
                        },
                        s"race-$index"
                    )
                }
                threads.foreach(_.start())
                start.countDown()
                threads.foreach(_.join(180000))
                val reports = outcomes.map(_.get().fold(error => throw error, identity))
                for (month <- Month.selected) {
                    val results = reports.map(_.results.find(_.name == month.value).get)
                    val outcome =
                        results.map(result => s"${result.success} ${result.message}").mkString(" | ")
                    println(s"[direct] race $month: $outcome")
                    // Guaranteed: one creation per key. The other run reuses it or fails the month without
                    // altering the winner. RustFS answers the losing commit with 412, which is permanent.
                    val (created, other) = results.partition(_.message.startsWith("downloaded"))
                    assert(created.size == 1)
                    assert(other.forall(result => !result.success || result.message.startsWith("reused")))
                    assert(bytes(client, settings, raw(month)).sameElements(payload(month)._1))
                }
                assert(noPendingUploads(client, settings))
                assert(keys(client, settings, directRuns).size == reports.count(_.success))
                val third = run(settings, base, decoder = pinnedDecoder)
                assert(third.success && third.results.forall(_.message.startsWith("reused")))
            }
        }
    }

    test("D: truncated and wrong-digest bodies leave no object and no pending multipart upload") {
        DisposableBucket("m24-test-") { (settings, client) =>
            val sent = large._1
            val wrong = sent.clone()
            wrong(wrong.length - 1) = (wrong.last ^ 1).toByte
            for (truncated <- Vector(true, false))
                Fixtures.server { (exchange, _) =>
                    if (truncated) {
                        // More than one part reaches RustFS before the connection drops.
                        exchange.sendResponseHeaders(200, sent.length.toLong)
                        exchange.getResponseBody.write(sent, 0, (partSize + 1024 * 1024).toInt)
                    } else Fixtures.respond(exchange, 200, wrong)
                } { (base, requests) =>
                    val report = run(settings, base, Vector(may), pinnedDecoder)
                    assert(!report.success && report.receipt.isEmpty)
                    assert(requests.get() == (if (truncated) policy.attempts else 1))
                    val expected =
                        if (truncated) "Incomplete TLC download" else "differ from the pinned SHA-256"
                    assert(report.results.head.message.contains(expected))
                    assert(keys(client, settings, "nyc_raw/").isEmpty && noPendingUploads(client, settings))
                    println(s"[direct] D truncated=$truncated: ${report.results.head.message}")
                }
        }
    }

    test("E: an object first published through the disk-buffered upload path is reused") {
        DisposableBucket("m24-test-") { (settings, client) =>
            Using.resource(new S3aObjectStore(settings)) { store =>
                store.ensureBucket()
                val publisher = new ObjectPublisher(store, new StorageOperations())
                assert(publisher.publish(StorageLayout.rawTrip(june), Payload.memory(small._1)) == "uploaded")
            }
            val before = head(client, settings, june)
            Fixtures.server((exchange, _) => serve(exchange)) { (base, requests) =>
                val report = run(settings, base, Vector(june))
                assert(report.success && requests.get() == 0 &&
                    report.results.head.message.startsWith("reused"))
                assert(head(client, settings, june) == before)
            }
        }
    }
}
