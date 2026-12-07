package nyctaxi.shared

import java.io.IOException
import org.apache.hadoop.fs.{FSDataInputStream, FSDataOutputStream, LocalFileSystem, Path}
import org.apache.hadoop.fs.permission.FsPermission
import org.apache.hadoop.util.Progressable

/** Local file system whose operations can fail on demand, so production code needs no test hook. */
class FaultyFileSystem extends LocalFileSystem {
    import FaultyFileSystem.check

    override def open(path: Path, bufferSize: Int): FSDataInputStream = {
        check("open", path)
        super.open(path, bufferSize)
    }

    override def delete(path: Path, recursive: Boolean): Boolean = {
        check("delete", path)
        super.delete(path, recursive)
    }

    override def rename(from: Path, to: Path): Boolean = {
        check("rename", to)
        super.rename(from, to)
    }

    override def create(
        path: Path,
        permission: FsPermission,
        overwrite: Boolean,
        bufferSize: Int,
        replication: Short,
        blockSize: Long,
        progress: Progressable
    ): FSDataOutputStream = {
        check("create", path)
        super.create(path, permission, overwrite, bufferSize, replication, blockSize, progress)
    }
}

object FaultyFileSystem {
    /** Session settings that replace the `file` scheme, without Hadoop's cache of earlier instances. */
    val settings: Map[String, String] = Map(
        "spark.hadoop.fs.file.impl" -> classOf[FaultyFileSystem].getName,
        "spark.hadoop.fs.file.impl.disable.cache" -> "true"
    )

    private final case class Fault(operation: String, fragment: String, error: () => Throwable)

    @volatile private var faults = Vector.empty[Fault]

    /** Makes one kind of operation fail on every path containing `fragment` while `action` runs.
      * Calls can be nested to combine faults.
      */
    def failing[A](
        operation: String,
        fragment: String,
        error: () => Throwable = () => new IOException("Injected")
    )(action: => A): A = {
        val outer = faults
        faults = outer :+ Fault(operation, fragment, error)
        try action
        finally faults = outer
    }

    private def check(operation: String, path: Path): Unit =
        faults.find(fault => fault.operation == operation && path.toString.contains(fault.fragment))
            .foreach(fault => throw fault.error())
}
