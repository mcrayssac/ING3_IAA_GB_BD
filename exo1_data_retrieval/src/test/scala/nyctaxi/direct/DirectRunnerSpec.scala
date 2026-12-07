package nyctaxi.direct

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import com.sun.net.httpserver.HttpExchange
import java.net.URI
import java.nio.charset.StandardCharsets
import java.nio.file.AccessDeniedException
import java.time.{Duration, Instant}
import java.util.concurrent.atomic.AtomicBoolean
import nyctaxi.contract.{DecodedShape, Month, StorageKey, StorageLayout, TripPin}
import nyctaxi.shared.{
    Digest, DownloadPolicy, Fixtures, HttpDownload, ObjectInfo, RemoteVerifier, StorageAccessFailure,
    Verification
}
import nyctaxi.shared.StorageFixtures.{MemoryStore, policy}
import org.scalatest.funsuite.AnyFunSuite
import scala.collection.concurrent.TrieMap
import scala.jdk.CollectionConverters._
import scala.util.Using

/** Direct retrieval against an in-memory bucket, a local HTTP server, injected pins, and a fake decoder.
  * Real S3A buffering and Spark decoding are covered by `DirectIntegrationSpec`.
  */
class DirectRunnerSpec extends AnyFunSuite {
    private val mapper = new ObjectMapper()
    private val (may, june, july) = (Month("2026-05"), Month("2026-06"), Month("2026-07"))
    private val shape = DecodedShape("message schema {}", """{"type":"struct","fields":[]}""", 10L)
    private val http = DownloadPolicy(Duration.ofSeconds(1), Duration.ofSeconds(2), 1, 1L)

    private def body(month: Month): Array[Byte] = s"trip file of $month".getBytes(StandardCharsets.UTF_8)
    private def pin(month: Month): TripPin = TripPin(body(month).length, Digest.sha256(body(month)), shape)
    private def decoded(rows: Long): Verification =
        Verification(
            shape.parquetSchema,
            shape.sparkSchema,
            rows,
            Instant.now.toString,
            "21",
            "2.13",
            "4.2.0"
        )
    private val pinned: RemoteVerifier = new RemoteVerifier {
        override def verify(key: StorageKey): Verification = decoded(shape.rowCount)
    }
    private def requested(exchange: HttpExchange): Month =
        Month(exchange.getRequestURI.getPath.stripPrefix("/"))
    private def serveAll(exchange: HttpExchange): Unit =
        Fixtures.respond(exchange, 200, body(requested(exchange)))
    private def raw(month: Month): String = StorageLayout.rawTrip(month).value

    private def run(
        store: MemoryStore,
        base: URI,
        months: Vector[Month] = Month.selected,
        verifier: RemoteVerifier = pinned
    ): DirectReport = Using.resource(new HttpDownload(http)) { client =>
        val runner = new DirectRunner(
            store,
            verifier,
            client,
            pin,
            month => base.resolve(month.value),
            policy,
            _ => ()
        )
        runner.run(DirectConfig.parse(Map.empty).copy(months = months))
    }

    test("the first log line names the resolved target without credentials") {
        Fixtures.server((exchange, _) => serveAll(exchange)) { (base, _) =>
            val lines = Vector.newBuilder[String]
            val settings = Map("S3_BUCKET" -> "other-bucket", "S3_SECRET_KEY" -> "runner-secret")
            val config = DirectConfig.parse(settings)
            Using.resource(new HttpDownload(http)) { client =>
                val runner = new DirectRunner(
                    new MemoryStore(),
                    pinned,
                    client,
                    pin,
                    month => base.resolve(month.value),
                    policy,
                    line => lines += line
                )
                assert(runner.run(config.copy(months = Vector(may))).success)
            }
            val logged = lines.result()
            assert(logged.head ==
                "Target s3a://other-bucket at http://localhost:9000, master local[2], months 2026-05")
            assert(!logged.exists(_.contains("runner-secret")))
        }
    }

    private def receipts(store: MemoryStore): Vector[String] =
        store.entries.keys.filter(_.startsWith("nyc_metadata/tlc/direct-runs/")).toVector.sorted

    private def objects(store: MemoryStore, report: DirectReport): Vector[JsonNode] =
        mapper.readTree(store.entries(report.receipt.get.value)).path("objects").elements().asScala.toVector

    test("an empty bucket gets every month downloaded, verified, and one receipt with transfer details") {
        Fixtures.server((exchange, _) => serveAll(exchange)) { (base, requests) =>
            val store = new MemoryStore()
            val report = run(store, base)
            assert(report.success && requests.get() == 3 &&
                receipts(store) == Vector(report.receipt.get.value))
            assert(report.results.forall(_.message.startsWith("downloaded, remote SHA-256 verified")))
            Month.selected.foreach(month => assert(store.entries(raw(month)).sameElements(body(month))))
            for ((entry, month) <- objects(store, report).zip(Month.selected)) {
                val source = entry.path("source")
                assert(entry.path("action").asText() == "downloaded")
                assert(source.path("requestedUrl").asText() == base.resolve(month.value).toString)
                assert(source.path("finalUrl").asText() == base.resolve(month.value).toString)
                Instant.parse(source.path("retrievedAt").asText())
            }
        }
    }

    test("a rerun reuses every month without HTTP and adds exactly one receipt") {
        Fixtures.server((exchange, _) => serveAll(exchange)) { (base, requests) =>
            val store = new MemoryStore()
            val first = run(store, base)
            val accepted = store.entries.view.mapValues(_.clone()).toMap
            val writes = store.writes.size
            val second = run(store, base)
            assert(first.success && second.success && second.receipt != first.receipt && requests.get() == 3)
            assert(second.results.forall(_.message.startsWith("reused")))
            assert(store.writes.size == writes + 1 && receipts(store).size == 2)
            accepted.foreach { case (key, bytes) => assert(store.entries(key).sameElements(bytes)) }
            for (entry <- objects(store, second)) {
                assert(entry.path("action").asText() == "reused")
                assert(entry.path("source").fieldNames().asScala.toVector == Vector("requestedUrl"))
            }
        }
    }

    test("a truncated response is retried within the budget, then fails without an object or receipt") {
        Fixtures.server { (exchange, _) =>
            val sent = body(requested(exchange))
            exchange.sendResponseHeaders(200, sent.length.toLong)
            exchange.getResponseBody.write(sent, 0, 5)
        } { (base, requests) =>
            val store = new MemoryStore()
            val report = run(store, base, Vector(may))
            assert(!report.success && report.receipt.isEmpty && requests.get() == policy.attempts)
            assert(report.results.head.message.startsWith("Incomplete TLC download for 2026-05: 5 of"))
            assert(store.entries.isEmpty && store.aborts == policy.attempts)
        }
    }

    test("a full-length body with a wrong SHA-256 is never retried and creates nothing") {
        Fixtures.server { (exchange, _) =>
            Fixtures.respond(exchange, 200, body(requested(exchange)).map(b => (b ^ 1).toByte))
        } { (base, requests) =>
            val store = new MemoryStore()
            val report = run(store, base, Vector(may))
            assert(!report.success && report.receipt.isEmpty && requests.get() == 1)
            val message = report.results.head.message
            assert(message.contains("differ from the pinned SHA-256. No object was created."))
            assert(store.entries.isEmpty && store.aborts == 1)
        }
    }

    test("HTTP 404 is permanent with one request, while 503 then 200 is retried and succeeds") {
        Fixtures.server((exchange, _) => Fixtures.respond(exchange, 404, Array.emptyByteArray)) {
            (base, requests) =>
                val store = new MemoryStore()
                val report = run(store, base, Vector(may))
                assert(!report.success && report.results.head.message == "HTTP 404" && requests.get() == 1)
                assert(store.entries.isEmpty)
        }
        Fixtures.server { (exchange, number) =>
            if (number == 1) Fixtures.respond(exchange, 503, Array.emptyByteArray) else serveAll(exchange)
        } { (base, requests) =>
            val report = run(new MemoryStore(), base, Vector(may))
            assert(report.success && requests.get() == 2 &&
                report.results.head.message.startsWith("downloaded"))
        }
    }

    test("an existing object with different bytes stays untouched, fails, and makes no request") {
        for (content <- Vector(Array[Byte](1), body(may).map(b => (b ^ 1).toByte)))
            Fixtures.server((exchange, _) => serveAll(exchange)) { (base, requests) =>
                val store = new MemoryStore()
                store.entries(raw(may)) = content.clone()
                val report = run(store, base, Vector(may))
                assert(!report.success && report.receipt.isEmpty && requests.get() == 0)
                assert(report.results.head.message.matches("Remote (size|SHA-256) conflict: .*"))
                assert(store.entries(raw(may)).sameElements(content) && store.writes.isEmpty)
            }
    }

    test("a failed month does not stop the others, and a rerun completes only the missing month") {
        val failJune = new AtomicBoolean(true)
        val served = TrieMap.empty[String, Int]
        Fixtures.server { (exchange, _) =>
            val month = requested(exchange)
            served.updateWith(month.value)(count => Some(count.getOrElse(0) + 1))
            if (month == june && failJune.get()) Fixtures.respond(exchange, 404, Array.emptyByteArray)
            else serveAll(exchange)
        } { (base, _) =>
            val store = new MemoryStore()
            val first = run(store, base)
            assert(first.results.map(_.success) == Vector(true, false, true) && first.receipt.isEmpty)
            assert(store.entries.contains(raw(may)) && !store.entries.contains(raw(june)) &&
                receipts(store).isEmpty)
            failJune.set(false)
            val second = run(store, base)
            assert(second.success && receipts(store) == Vector(second.receipt.get.value))
            assert(served.toMap == Map(may.value -> 1, june.value -> 2, july.value -> 1))
            assert(objects(store, second).map(_.path("action").asText()) ==
                Vector("reused", "downloaded", "reused"))
        }
    }

    test("a decoded shape that differs from the pin fails its month and prevents the receipt") {
        Fixtures.server((exchange, _) => serveAll(exchange)) { (base, _) =>
            val store = new MemoryStore()
            val wrongMay = new RemoteVerifier {
                override def verify(key: StorageKey): Verification =
                    decoded(if (key.value.contains("2026-05")) 99L else shape.rowCount)
            }
            val report = run(store, base, verifier = wrongMay)
            assert(report.results.map(_.success) == Vector(false, true, true) && report.receipt.isEmpty)
            assert(report.results.head.message.contains("schemas or row count differ from the pin"))
            // The committed object stays for manual inspection, as the runner's LIMIT states.
            assert(store.entries.contains(raw(may)) && receipts(store).isEmpty)
        }
    }

    test("access denial and interruption stop the whole run before later months") {
        Fixtures.server((exchange, _) => serveAll(exchange)) { (base, requests) =>
            val denied = new MemoryStore() {
                override def stat(key: StorageKey): Option[ObjectInfo] =
                    if (key.value.contains("2026-06")) throw new AccessDeniedException("denied")
                    else super.stat(key)
            }
            intercept[StorageAccessFailure](run(denied, base))
            assert(requests.get() == 1 && !denied.entries.contains(raw(july)) && receipts(denied).isEmpty)
            val stopped = new MemoryStore()
            val interrupting = new RemoteVerifier {
                override def verify(key: StorageKey): Verification = throw new InterruptedException("stop")
            }
            intercept[InterruptedException](run(stopped, base, verifier = interrupting))
            assert(requests.get() == 2 && stopped.entries.keySet == Set(raw(may)))
        }
    }
}
