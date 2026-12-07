package nyctaxi.shared

import java.nio.file.{Files, Path}
import scala.jdk.CollectionConverters._
import scala.util.Using

/** Temporary directories of the test JVM, deleted with their content when it exits. */
object TemporaryDirectory {
    /** Creates one directory that the test may fill freely. */
    def create(prefix: String): Path = {
        val directory = Files.createTempDirectory(prefix)
        sys.addShutdownHook {
            Using.resource(Files.walk(directory))(_.iterator().asScala.toVector.reverse.foreach(Files.delete))
        }
        directory
    }
}
