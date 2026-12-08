package nyctaxi.validation

import com.fasterxml.jackson.databind.ObjectMapper
import nyctaxi.contract.{Month, PublishedRow, SourceSchema, StorageKey, StorageLayout}
import nyctaxi.shared.{Digest, DisposableBucket, SparkSessions, StorageSettings}
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.scalatest.DoNotDiscover
import org.scalatest.funsuite.AnyFunSuite
import software.amazon.awssdk.core.sync.RequestBody
import software.amazon.awssdk.services.s3.S3Client
import software.amazon.awssdk.services.s3.model._
import scala.jdk.CollectionConverters._

/** The publication steps against the running RustFS, observed through the SDK rather than through S3A.
  * Explicit testOnly invocation is required. Every object belongs to a unique disposable bucket.
  */
@DoNotDiscover
class ValidationIntegrationSpec extends AnyFunSuite with LakeFixtures {
    // The production session, so the S3A settings of the command are the ones under test.
    override protected lazy val spark: SparkSession =
        SparkSessions.open("validation-integration", "local[2]", StorageSettings.parse(sys.env).hadoop)

    /** One disposable bucket holding the lookup and two raw months, May as the witness. */
    private final class Remote(val settings: StorageSettings, client: S3Client) {
        private val root = StorageLayout.bucketRoot(settings.bucket)
        put(StorageLayout.zoneLookup.value, lookup)
        put(StorageLayout.rawTrip(may).value, parquet(Seq(ordinary(may), unusable), SourceSchema.A))
        putJune(Seq(ordinary(june), unusable, unusable))

        def put(key: String, bytes: Array[Byte]): Unit = client.putObject(
            PutObjectRequest.builder().bucket(settings.bucket).key(key).build(),
            RequestBody.fromBytes(bytes)
        )

        def putJune(rows: Seq[SourceRow]): Unit =
            put(StorageLayout.rawTrip(june).value, parquet(rows, SourceSchema.B))

        def delete(key: StorageKey): Unit =
            client.deleteObject(DeleteObjectRequest.builder().bucket(settings.bucket).key(key.value).build())

        def run(months: Month*): ValidationReport = runner(publishCleaned = false).run(months.toVector)

        def publish(months: Month*): ValidationReport = runner(publishCleaned = true).run(months.toVector)

        private def runner(publishCleaned: Boolean): ValidationRunner =
            new ValidationRunner(
                spark,
                root,
                settings.endpoint.toString,
                Digest.sha256(lookup),
                publishCleaned
            )

        /** Size, ETag, and modification time of every key, empty directory markers included. */
        def objects: Map[String, (Long, String, String)] =
            client.listObjectsV2Paginator(ListObjectsV2Request.builder().bucket(settings.bucket).build())
                .contents().asScala.map(found =>
                    found.key() -> ((found.size().longValue, found.eTag(), found.lastModified().toString))
                ).toMap

        def objects(month: Month): Map[String, (Long, String, String)] =
            objects.filter { case (key, _) => !key.startsWith("nyc_raw/") && key.contains(month.value) }

        def quarantined(month: Month): DataFrame =
            spark.read.parquet(StorageLayout.uri(root, StorageLayout.quarantine(month)))

        def cleaned: DataFrame =
            spark.read.parquet(StorageLayout.uri(root, StorageKey("nyc_cleaned/yellow_tripdata/")))

        /** Keys that the summary of a month declares, with the summary itself. */
        def declared(month: Month): Set[String] =
            declared(StorageLayout.validationSummary(month), "quarantine")

        /** Keys that the publication receipt of a month declares, with the receipt itself. */
        def declaredCleaned(month: Month): Set[String] =
            declared(StorageLayout.publicationReceipt(month), "cleaned")

        private def declared(marker: StorageKey, partition: String): Set[String] = {
            val request = GetObjectRequest.builder().bucket(settings.bucket).key(marker.value).build()
            val json = new ObjectMapper().readTree(client.getObjectAsBytes(request).asByteArray())
            json.path(partition).path("objects").findValuesAsText("key").asScala.toSet + marker.value
        }

        def noPendingUpload: Boolean =
            client.listMultipartUploads(ListMultipartUploadsRequest.builder().bucket(settings.bucket).build())
                .uploads().isEmpty
    }

    private def withRemote(action: Remote => Unit): Unit =
        DisposableBucket("m32-test-")((settings, client) => action(new Remote(settings, client)))

    test("A: staged files become the partition, and the bucket gains only declared objects") {
        withRemote { remote =>
            val inputs = remote.objects
            assert(remote.run(may, june).success)
            val created = remote.objects.keySet -- inputs.keySet
            info(s"created ${created.toVector.sorted.mkString(", ")}")
            assert(created == remote.declared(may) ++ remote.declared(june))
            assert(inputs.forall { case (key, state) => remote.objects(key) == state })
            assert(remote.quarantined(may).count() == 1L && remote.quarantined(june).count() == 2L)
            assert(!remote.quarantined(may).columns.contains("request_source") && remote.noPendingUpload)
        }
    }

    test("B: a replay without rejected rows removes every older part and leaves the witness month alone") {
        withRemote { remote =>
            assert(remote.run(may, june).success)
            val witness = remote.objects(may)
            val older = remote.objects(june)
            remote.putJune(Seq(ordinary(june)))
            assert(remote.run(june).success)
            val replayed = remote.objects(june)
            assert(replayed.keySet == remote.declared(june) && replayed.size == 2)
            assert((replayed.keySet & older.keySet) == Set(StorageLayout.validationSummary(june).value))
            assert(remote.quarantined(june).isEmpty && remote.objects(may) == witness)
            assert(!remote.objects.keySet.exists(key => key.contains("_staging") || key.endsWith("/")))
            assert(remote.noPendingUpload)
        }
    }

    test("C: blocked months leave every object untouched, including the production lookup check") {
        withRemote { remote =>
            assert(remote.run(may, june).success)
            val before = remote.objects
            // Without an injected checksum, the official lookup is expected and the generated one is refused.
            val refused = new ValidationRunner(
                spark,
                StorageLayout.bucketRoot(remote.settings.bucket),
                remote.settings.endpoint.toString
            ).run(Vector(may, june))
            assert(refused.results.map(_.status) == Vector("BLOCKED", "BLOCKED") && remote.objects == before)
            remote.delete(StorageLayout.rawTrip(june))
            val missing = remote.run(june)
            assert(missing.results.map(_.toString) ==
                Vector("2026-06: BLOCKED Missing raw object nyc_raw/yellow_tripdata_2026-06.parquet"))
            assert(remote.objects == before - StorageLayout.rawTrip(june).value)
        }
    }

    test("D: leftovers of a stopped run, markers included, are removed and never published") {
        withRemote { remote =>
            assert(remote.run(may, june).success)
            val staging = StorageLayout.quarantineStaging(june).value
            remote.put(s"${staging}yellow_tripdata/part-old.snappy.parquet", Array(1.toByte))
            remote.put(s"${staging}yellow_tripdata/_temporary/0/", Array.emptyByteArray)
            remote.delete(StorageLayout.validationSummary(june))
            assert(remote.run(june).success && remote.objects(june).keySet == remote.declared(june))
            assert(remote.quarantined(june).count() == 2L)
        }
    }

    test("E: a stopped first run leaves at most one empty marker, which readers ignore") {
        withRemote { remote =>
            val inputs = remote.objects.keySet
            remote.put(s"${StorageLayout.quarantineStaging(june)}yellow_tripdata/part-old", Array(1.toByte))
            assert(remote.run(june).success)
            assert(remote.objects.keySet == inputs ++ remote.declared(june) + "nyc_quarantine/")
            assert(remote.objects("nyc_quarantine/")._1 == 0L && remote.quarantined(june).count() == 2L)
        }
    }

    test("F: a publication adds only declared objects, and its replay leaves the other month alone") {
        withRemote { remote =>
            val inputs = remote.objects
            assert(remote.publish(may, june).success)
            val created = remote.objects.keySet -- inputs.keySet
            info(s"created ${created.toVector.sorted.mkString(", ")}")
            val months = Vector(may, june)
            assert(created == months.flatMap(month =>
                remote.declared(month) ++ remote.declaredCleaned(month)
            ).toSet)
            assert(inputs.forall { case (key, state) => remote.objects(key) == state })
            assert(remote.cleaned.columns.toSeq == PublishedRow.schema.fieldNames.toSeq)
            val witness = remote.objects(may)
            val older = remote.objects(june)
            remote.putJune(Seq(ordinary(june), ordinary(june), unusable))
            assert(remote.publish(june).success)
            val markers = Set(StorageLayout.validationSummary(june), StorageLayout.publicationReceipt(june))
            assert(remote.objects(june).keySet == remote.declared(june) ++ remote.declaredCleaned(june))
            assert((remote.objects(june).keySet & older.keySet) == markers.map(_.value))
            assert(remote.cleaned.count() == 3L && remote.objects(may) == witness && remote.noPendingUpload)
            // Validating again must not touch the cleaned objects or their receipt.
            val certified = remote.objects.filter { case (key, _) => key.contains("cleaned") }
            assert(remote.run(june).success)
            assert(remote.objects.filter { case (key, _) => key.contains("cleaned") } == certified)
        }
    }
}
