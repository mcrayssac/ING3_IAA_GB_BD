package nyctaxi.publication

import com.fasterxml.jackson.databind.ObjectMapper
import java.nio.file.{Files, Path}
import java.time.Instant
import nyctaxi.contract.{Month, StorageLayout}
import nyctaxi.shared.{Digest, Provenance, ProvenanceCodec, ProvenanceFiles, Verification}

/** Small fixtures exercise publication without TLC downloads or Docker in ordinary tests. */
object PublicationFixtures {
    def config(root: Path): UploadConfig = UploadConfig.parse(
        Array.empty,
        Map("TAXI_MONTHS" -> "2026-05", "RAW_DIR" -> "raw"),
        root = root
    )

    /** Writes accepted file/sidecar pairs directly, as retrieval would have promoted them. */
    def stage(root: Path, bytes: Array[Byte], report: Verification): PublicationInputs = {
        val raw = Files.createDirectories(root.resolve("raw"))
        Month.selected.foreach { month =>
            val file = Files.write(raw.resolve(StorageLayout.tripFilename(month)), bytes)
            val source = StorageLayout.tripSource(month).toString
            Files.write(
                ProvenanceFiles.metadata(file),
                ProvenanceCodec.toBytes(Provenance(
                    month.value,
                    StorageLayout.tripFilename(month),
                    source,
                    source,
                    Instant.now().toString,
                    bytes.length,
                    Digest.sha256(bytes),
                    report
                ))
            )
        }
        val mapper = new ObjectMapper()
        val descriptor = mapper.readTree(PublicationInputs.descriptor)
        val refs = Files.createDirectories(root.resolve("data/reference/tlc/20260919T204934Z"))
        val files = descriptor.path("files")
        for (i <- 0 until files.size()) {
            val node = files.get(i).asInstanceOf[com.fasterxml.jackson.databind.node.ObjectNode]
            val content = s"reference fixture $i".getBytes(java.nio.charset.StandardCharsets.UTF_8)
            Files.write(refs.resolve(node.path("filename").asText()), content)
            node.put("bytes", content.length).put("sha256", Digest.sha256(content))
        }
        new PublicationInputs(mapper.writeValueAsBytes(descriptor))
    }
}
