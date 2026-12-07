package nyctaxi.shared

import java.util.UUID
import software.amazon.awssdk.auth.credentials.{AwsBasicCredentials, StaticCredentialsProvider}
import software.amazon.awssdk.regions.Region
import software.amazon.awssdk.services.s3.{S3Client, S3Configuration}
import software.amazon.awssdk.services.s3.model._
import scala.jdk.CollectionConverters._

/** A uniquely named bucket for integration tests, emptied and deleted afterwards. Never nyc-taxi. */
object DisposableBucket {
    /** Runs `action` with settings for `<prefix><uuid>` and an SDK client, then removes every fixture. */
    def apply[A](prefix: String)(action: (StorageSettings, S3Client) => A): A = {
        val bucket = prefix + UUID.randomUUID().toString
        val config = StorageSettings.parse(sys.env ++ Map("S3_BUCKET" -> bucket))
        val client = S3Client.builder().endpointOverride(config.endpoint).region(Region.US_EAST_1)
            .credentialsProvider(StaticCredentialsProvider.create(AwsBasicCredentials.create(
                config.accessKey,
                config.secretKey
            )))
            .serviceConfiguration(S3Configuration.builder().pathStyleAccessEnabled(true).build()).build()
        try {
            client.createBucket(CreateBucketRequest.builder().bucket(bucket).build())
            action(config, client)
        } finally {
            try {
                // Never run a broad purge against nyc-taxi or a caller-supplied bucket.
                val uploads = client.listMultipartUploads(
                    ListMultipartUploadsRequest.builder().bucket(bucket).build()
                )
                uploads.uploads().asScala.foreach(upload =>
                    client.abortMultipartUpload(AbortMultipartUploadRequest.builder()
                        .bucket(bucket).key(upload.key()).uploadId(upload.uploadId()).build())
                )
                client.listObjectsV2Paginator(ListObjectsV2Request.builder().bucket(bucket).build())
                    .contents().asScala
                    .foreach(obj =>
                        client.deleteObject(
                            DeleteObjectRequest.builder().bucket(bucket).key(obj.key()).build()
                        )
                    )
                client.deleteBucket(DeleteBucketRequest.builder().bucket(bucket).build())
            } finally client.close()
        }
    }
}
