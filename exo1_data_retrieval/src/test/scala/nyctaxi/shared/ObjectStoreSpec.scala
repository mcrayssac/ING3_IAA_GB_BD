package nyctaxi.shared

import org.scalatest.funsuite.AnyFunSuite

/** S3A settings decide where upload parts are buffered, so both variants are pinned here. */
class ObjectStoreSpec extends AnyFunSuite {
    private val config = StorageSettings.parse(Map.empty)

    test("upload keeps disk buffering while the direct mode buffers bounded parts in memory") {
        val disk = S3aObjectStore.settings(config)
        assert(disk("fs.s3a.fast.upload.buffer") == "disk")
        assert(!disk.contains("fs.s3a.multipart.size") && !disk.contains("fs.s3a.fast.upload.active.blocks"))
        val memory = S3aObjectStore.settings(config, memoryBuffered = true)
        assert(memory("fs.s3a.fast.upload.buffer") == "array")
        assert(memory("fs.s3a.multipart.size") == "8M" && memory("fs.s3a.fast.upload.active.blocks") == "2")
        assert(memory -- S3aObjectStore.memoryBuffering.keys == disk - "fs.s3a.fast.upload.buffer")
    }
}
