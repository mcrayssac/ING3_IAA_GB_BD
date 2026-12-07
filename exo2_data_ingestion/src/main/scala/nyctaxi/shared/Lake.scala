package nyctaxi.shared

import java.io.{FileNotFoundException, InputStream}
import nyctaxi.contract.{StorageKey, StorageLayout}
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path
import scala.jdk.CollectionConverters._
import scala.util.Using

/** Key and size of one stored object. */
final case class StoredObject(key: StorageKey, bytes: Long)

/** Driver-side object access below the lake root (interfaces I4 and I5).
  *
  * Input: the root URI, `s3a://<bucket>` in production or `file://` in tests, and the Hadoop settings.
  * Output: reads, listings, removals, moves, and small writes, all addressed by `StorageKey`.
  * Failure: storage errors propagate, and a partial removal or a refused move throws.
  */
final class Lake(root: String, hadoop: Configuration) {
    private val fs = new Path(root).getFileSystem(hadoop)
    private val base = fs.makeQualified(new Path(root.stripSuffix("/") + "/"))

    /** Full URI of a key, for Spark readers and writers. */
    def uri(key: StorageKey): String = StorageLayout.uri(root, key)

    private def path(key: StorageKey): Path = new Path(uri(key))

    /** Streams one object through `use`, or returns None when the key has no object. */
    def read[A](key: StorageKey)(use: InputStream => A): Option[A] =
        try Some(Using.resource(fs.open(path(key)))(use))
        catch { case _: FileNotFoundException => None }

    /** Every object below a prefix in key order, or nothing when the prefix does not exist. */
    def list(prefix: StorageKey): Vector[StoredObject] =
        try {
            val files = fs.listFiles(path(prefix), true)
            Iterator.continually(files).takeWhile(_.hasNext).map(_.next()).map { file =>
                val relative = base.toUri.relativize(file.getPath.toUri).getPath
                StoredObject(StorageKey(relative), file.getLen)
            }.toVector.sortBy(_.key.value)
        } catch { case _: FileNotFoundException => Vector.empty }

    /** Deletes objects by key. An absent key is already deleted. */
    def remove(keys: Vector[StorageKey]): Unit =
        // S3A replaces the last object of a directory by an empty marker object, except in a bulk delete.
        Using.resource(fs.createBulkDelete(base)) { bulk =>
            for (page <- keys.map(path).grouped(bulk.pageSize())) {
                val failures = bulk.bulkDelete(page.asJava).asScala.map(_.getValue)
                if (failures.nonEmpty)
                    throw new java.io.IOException(failures.mkString("Delete failed: ", ", ", ""))
            }
        }

    /** Deletes a working directory with everything in it, including the empty markers that Spark creates. */
    def removeDirectory(prefix: StorageKey): Unit = {
        // LIMIT: S3A writes an empty marker object for a parent left without content. Here it only happens
        // when the very first run stopped while staging. Spark and S3A readers ignore the marker.
        fs.delete(path(prefix), true)
        require(!fs.exists(path(prefix)), s"Could not delete $prefix")
    }

    /** Moves one object to a key that does not exist. On S3 this is a server-side copy, then a delete. */
    def move(from: StorageKey, to: StorageKey): Unit =
        require(fs.rename(path(from), path(to)), s"Could not move $from to $to")

    /** Writes or replaces one small object, which becomes visible only when its stream closes. */
    def write(key: StorageKey, bytes: Array[Byte]): Unit = {
        val output = fs.create(path(key), true)
        // Never closed after a failed write, because closing an S3A stream publishes what it already holds.
        output.write(bytes)
        output.close()
    }
}
