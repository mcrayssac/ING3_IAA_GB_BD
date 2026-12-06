package nyctaxi.shared

import java.io.{ByteArrayInputStream, InputStream}
import java.nio.file.{Files, Path}

/** Bytes to publish, described by their size and SHA-256 and reopenable for each attempt. */
final case class Payload(bytes: Long, sha256: String, open: () => InputStream)

object Payload {
    /** Small content such as sidecars, descriptors, and receipts. */
    def memory(bytes: Array[Byte]): Payload =
        Payload(bytes.length, Digest.sha256(bytes), () => new ByteArrayInputStream(bytes))

    /** A reopenable file, checked once so retries never publish bytes that changed on disk. */
    def file(path: Path, size: Long, sha256: String): Payload = {
        require(
            Files.isRegularFile(path) && Files.size(path) == size && Digest.sha256(path) == sha256,
            s"Local size or SHA-256 mismatch: ${path.getFileName}"
        )
        Payload(size, sha256, () => Files.newInputStream(path))
    }
}
