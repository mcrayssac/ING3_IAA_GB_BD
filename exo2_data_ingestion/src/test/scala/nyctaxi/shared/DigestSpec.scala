package nyctaxi.shared

import java.io.ByteArrayInputStream
import java.nio.charset.StandardCharsets
import org.scalatest.funsuite.AnyFunSuite

class DigestSpec extends AnyFunSuite {
    private val abc = "abc".getBytes(StandardCharsets.UTF_8)
    private val abcSha256 = "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"

    test("SHA-256 is lowercase hexadecimal, as recorded in the source catalog") {
        assert(Digest.sha256(abc) == abcSha256)
        assert(Digest.stream(new ByteArrayInputStream(abc)) == ((3L, abcSha256)))
    }

    test("a stream longer than one chunk is counted and hashed completely") {
        val large = Array.tabulate(200000)(index => (index % 251).toByte)
        assert(Digest.stream(new ByteArrayInputStream(large)) == ((200000L, Digest.sha256(large))))
    }
}
