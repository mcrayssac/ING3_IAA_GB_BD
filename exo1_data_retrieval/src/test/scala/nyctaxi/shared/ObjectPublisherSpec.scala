package nyctaxi.shared

import java.io.IOException
import nyctaxi.contract.StorageKey
import org.scalatest.funsuite.AnyFunSuite

/** Conditional creation and remote reconciliation against an in-memory bucket. */
class ObjectPublisherSpec extends AnyFunSuite {
    import StorageFixtures._

    test("lost commit responses are reconciled from remote bytes before any second write") {
        val store = new MemoryStore() {
            override def create(key: StorageKey): ObjectWrite = {
                val underlying = super.create(key)
                new ObjectWrite {
                    override def output = underlying.output
                    override def abort(): Unit = underlying.abort()
                    override def commit(): Unit = {
                        underlying.commit(); throw new IOException("response lost")
                    }
                }
            }
        }
        val publisher = new ObjectPublisher(store, new StorageOperations(policy))
        assert(publisher.publish(StorageKey("object"), Payload.memory(Array[Byte](1, 2))) == "reused")
        assert(store.writes.toVector == Vector("object"))
    }

    test("changing input aborts an incomplete stream without committing or retrying") {
        val store = new MemoryStore()
        val payload = Payload.memory(Array[Byte](1, 2)).copy(sha256 = "0" * 64)
        val publisher = new ObjectPublisher(store, new StorageOperations(policy))
        intercept[IllegalArgumentException](publisher.publish(StorageKey("object"), payload))
        assert(store.writes.isEmpty && store.aborts == 1)
    }
}
