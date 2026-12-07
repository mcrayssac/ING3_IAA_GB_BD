package nyctaxi.shared

import java.io.InputStream
import java.security.MessageDigest
import java.util.HexFormat

/** SHA-256 of memory and streams in bounded memory.
  *
  * Input: bytes, or a stream that the caller closes.
  * Output: the lowercase hexadecimal SHA-256, as written in the source catalog, and the size of a stream.
  * Failure: I/O errors propagate. An interrupted thread stops between chunks.
  */
object Digest {
    private val chunkSize = 64 * 1024

    /** Hashes small content such as the zone lookup. */
    def sha256(bytes: Array[Byte]): String = hex(MessageDigest.getInstance("SHA-256").digest(bytes))

    /** Counts and hashes every byte of a stream, such as a raw trip object. */
    def stream(input: InputStream): (Long, String) = {
        val digest = MessageDigest.getInstance("SHA-256")
        val buffer = new Array[Byte](chunkSize)
        var total = 0L
        var count = input.read(buffer)
        while (count != -1) {
            Interrupts.check("Hashing")
            digest.update(buffer, 0, count)
            total += count
            count = input.read(buffer)
        }
        (total, hex(digest.digest()))
    }

    private def hex(bytes: Array[Byte]): String = HexFormat.of().formatHex(bytes)
}
