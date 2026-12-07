package nyctaxi.shared

import java.io.{IOException, InputStream}
import java.nio.file.AccessDeniedException
import java.time.Duration
import java.util.concurrent.{CountDownLatch, TimeoutException}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger}
import nyctaxi.contract.StorageKey
import org.scalatest.funsuite.AnyFunSuite

/** Retry budgets, access denial, and deadlines of storage operations, with in-memory resources. */
class StorageOperationsSpec extends AnyFunSuite {
    import StorageFixtures._

    test("transient operations have three attempts while access failures stop immediately") {
        val operations = new StorageOperations(policy)
        var attempts = 0
        intercept[IOException](operations.run { _ =>
            attempts += 1; throw new IOException("connection lost")
        })
        assert(attempts == 3)
        attempts = 0
        intercept[StorageAccessFailure](operations.run { _ =>
            attempts += 1; throw new AccessDeniedException("denied")
        })
        assert(attempts == 1)
    }

    test("HTTP statuses share the fetch classification: only 429 and 5xx are retried") {
        for (status <- Vector(400, 403, 404, 410))
            assert(!StorageFailures.retryable(new HttpDownload.HttpFailure(status)))
        for (status <- Vector(429, 500, 503))
            assert(StorageFailures.retryable(new HttpDownload.HttpFailure(status)))
        assert(StorageFailures.retryable(new IOException("Incomplete body")))
        assert(!StorageFailures.retryable(new PublicationConflict("Downloaded bytes differ")))
    }

    test("an interrupted caller lets the operation finish its cleanup uninterrupted before rethrowing") {
        val operations = new StorageOperations(policy)
        val started = new CountDownLatch(1)
        val cleaned = new AtomicBoolean(false)
        val caller = Thread.currentThread()
        new Thread(() => { started.await(); caller.interrupt() }).start()
        intercept[InterruptedException](operations.run { scope =>
            val released = new CountDownLatch(1)
            // Like closing a stalled body, cancellation releases the blocked operation.
            scope.onCancel(() => released.countDown())
            started.countDown()
            released.await()
            // Like an S3A multipart abort, this cleanup fails if its thread is interrupted.
            Thread.sleep(200)
            cleaned.set(true)
        })
        assert(cleaned.get() && !Thread.currentThread().isInterrupted)
    }

    test("stalled response bodies hit a deadline and release resources before retry") {
        val store = new MemoryStore() {
            val active = new AtomicInteger()
            val opened = new AtomicInteger()
            override def open(key: StorageKey): InputStream = {
                assert(active.incrementAndGet() == 1)
                opened.incrementAndGet()
                new InputStream {
                    private val closed = new java.util.concurrent.atomic.AtomicBoolean(false)
                    override def read(): Int = { Thread.sleep(10000); -1 }
                    override def close(): Unit =
                        if (closed.compareAndSet(false, true)) active.decrementAndGet()
                }
            }
        }
        store.entries("object") = Array[Byte](1)
        val fast = policy.copy(operationTimeout = Duration.ofMillis(80))
        val publisher = new ObjectPublisher(store, new StorageOperations(fast))
        val payload = Payload.memory(Array[Byte](1))
        val error = intercept[TimeoutException](publisher.publish(StorageKey("object"), payload))
        assert(error.getMessage == "Operation exceeded its 80 ms deadline")
        assert(store.opened.get() == 3 && store.active.get() == 0 && store.writes.isEmpty)
    }
}
