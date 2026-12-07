package nyctaxi.shared

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path}
import nyctaxi.contract.StorageKey
import org.apache.hadoop.conf.Configuration
import org.scalatest.funsuite.AnyFunSuite

class LakeSpec extends AnyFunSuite {
    private def withLake(action: (Lake, Path) => Unit): Unit = {
        val root = TemporaryDirectory.create("lake-spec-")
        action(new Lake(root.toUri.toString, new Configuration()), root)
    }

    private def key(value: String): StorageKey = StorageKey(value)

    private def text(lake: Lake, value: String): Option[String] =
        lake.read(key(value))(stream => new String(stream.readAllBytes(), UTF_8))

    test("objects are written, replaced, read, and listed by key below the root") {
        withLake { (lake, _) =>
            lake.write(key("a/source_month=2026-05/two"), "22".getBytes(UTF_8))
            lake.write(key("a/one"), "old".getBytes(UTF_8))
            lake.write(key("a/one"), "1".getBytes(UTF_8))
            assert(text(lake, "a/one").contains("1") && text(lake, "a/absent").isEmpty)
            assert(lake.list(key("a/")) == Vector(
                StoredObject(key("a/one"), 1L),
                StoredObject(key("a/source_month=2026-05/two"), 2L)
            ))
            assert(lake.list(key("absent/")).isEmpty)
        }
    }

    test("removals affect only the given keys, and absent keys are already removed") {
        withLake { (lake, root) =>
            Vector("a/1", "a/2", "b/1", "b/c/2").foreach(name => lake.write(key(name), Array(1.toByte)))
            lake.remove(Vector(key("a/1"), key("a/absent")))
            lake.remove(Vector.empty)
            assert(lake.list(key("a/")).map(_.key.value) == Vector("a/2"))
            lake.removeDirectory(key("b/"))
            lake.removeDirectory(key("absent/"))
            assert(!Files.exists(root.resolve("b")) && Files.exists(root.resolve("a/2")))
        }
    }

    test("a move keeps the bytes, and a refused move or removal throws") {
        withLake { (lake, _) =>
            lake.write(key("from/1"), "kept".getBytes(UTF_8))
            lake.move(key("from/1"), key("to/new/1"))
            assert(text(lake, "to/new/1").contains("kept") && lake.list(key("from/")).isEmpty)
            intercept[Exception](lake.move(key("from/1"), key("to/2")))
            // A nonempty directory is not an object, so its removal by key is refused.
            intercept[java.io.IOException](lake.remove(Vector(key("to"))))
            assert(text(lake, "to/new/1").contains("kept"))
        }
    }
}
