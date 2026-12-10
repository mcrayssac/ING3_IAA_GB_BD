package nyctaxi.validation

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path}
import nyctaxi.contract.{Month, SchemaVariant, SourceSchema, StorageKey, StorageLayout}
import nyctaxi.shared.{Digest, FaultyFileSystem, TemporaryDirectory}
import nyctaxi.warehouse.MemoryWarehouse
import org.scalatest.Suite
import scala.collection.mutable.ArrayBuffer
import scala.jdk.CollectionConverters._
import scala.util.Using

/** A disposable lake on the local disk, with generated raw months and a generated zone lookup. */
trait LakeFixtures extends TripFixtures { this: Suite =>
    override protected def settings: Map[String, String] = FaultyFileSystem.settings

    protected val unusable: SourceRow = only("VendorID" -> 2, "trip_distance" -> -1.0, "DOLocationID" -> 999)
    protected val lookup: Array[Byte] =
        ("\"LocationID\",\"Borough\"\r\n" + locationIds.map(id => s"$id,\"Queens\"\r\n").mkString).getBytes(
            UTF_8
        )

    /** Bytes of one Parquet file holding the given source rows. */
    protected def parquet(rows: Seq[SourceRow], variant: SchemaVariant): Array[Byte] = {
        val directory = TemporaryDirectory.create("raw-month-").resolve("data")
        raw(rows, variant).coalesce(1).write.parquet(directory.toUri.toString)
        val part = Using.resource(Files.list(directory))(
            _.iterator().asScala.find(_.getFileName.toString.endsWith(".parquet")).get
        )
        Files.readAllBytes(part)
    }

    /** One local lake root, prepared with a lookup and, when given, raw months. Its warehouse is held in
      * memory and receives rows only from the runs that load it.
      */
    protected final class LocalLake(months: (Month, Seq[SourceRow])*) {
        val directory: Path = TemporaryDirectory.create("validation-lake-")
        val root: String = directory.toUri.toString
        val warehouse: MemoryWarehouse = new MemoryWarehouse()
        put(StorageLayout.zoneLookup, lookup)
        months.foreach { case (month, rows) => putRaw(month, rows) }

        def path(key: StorageKey): Path = directory.resolve(key.value)

        def put(key: StorageKey, bytes: Array[Byte]): Unit = {
            Files.createDirectories(path(key).getParent)
            Files.write(path(key), bytes)
        }

        def putRaw(month: Month, rows: Seq[SourceRow]): Unit = {
            val variant = if (month == may) SourceSchema.A else SourceSchema.B
            put(StorageLayout.rawTrip(month), parquet(rows, variant))
        }

        def run(months: Month*): ValidationReport = run(Digest.sha256(lookup), months: _*)

        def run(lookupSha256: String, months: Month*): ValidationReport =
            runner(lookupSha256, publishCleaned = false, loadWarehouse = false).run(months.toVector)

        /** Validates the months and publishes their cleaned rows. */
        def publish(months: Month*): ValidationReport =
            runner(Digest.sha256(lookup), publishCleaned = true, loadWarehouse = false).run(months.toVector)

        /** Validates the months and loads their accepted rows into the warehouse. */
        def load(months: Month*): ValidationReport =
            runner(Digest.sha256(lookup), publishCleaned = false, loadWarehouse = true).run(months.toVector)

        /** Validates the months, publishes their cleaned rows, and loads them into the warehouse. */
        def publishAndLoad(months: Month*): ValidationReport =
            runner(Digest.sha256(lookup), publishCleaned = true, loadWarehouse = true).run(months.toVector)

        private def runner(lookupSha256: String, publishCleaned: Boolean, loadWarehouse: Boolean)
            : ValidationRunner =
            new ValidationRunner(
                spark,
                root,
                "http://test",
                lookupSha256,
                publishCleaned,
                Option.when(loadWarehouse)(warehouse),
                log = logged += _
            )

        /** Progress lines of every run on this lake. */
        val logged: ArrayBuffer[String] = ArrayBuffer.empty

        /** SHA-256 of every file by relative path, except the checksum files that Hadoop adds locally. */
        def snapshot: Map[String, String] =
            Using.resource(
                Files.walk(directory)
            )(_.iterator().asScala.filter(Files.isRegularFile(_)).toVector)
                .filterNot(_.getFileName.toString.endsWith(".crc"))
                .map(file =>
                    directory.relativize(file).toString -> Digest.sha256(Files.readAllBytes(file))
                ).toMap

        /** Files of the snapshot that belong to the outputs of one month. */
        def outputs(month: Month): Map[String, String] = snapshot.filter { case (name, _) =>
            !name.startsWith("nyc_raw/") && name.contains(month.value)
        }

        def summary(month: Month): Option[JsonNode] = json(StorageLayout.validationSummary(month))

        def receipt(month: Month): Option[JsonNode] = json(StorageLayout.publicationReceipt(month))

        private def json(key: StorageKey): Option[JsonNode] =
            Option.when(Files.exists(path(key)))(new ObjectMapper().readTree(Files.readAllBytes(path(key))))
    }
}
