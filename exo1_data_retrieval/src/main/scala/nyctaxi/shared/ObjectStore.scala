package nyctaxi.shared

import java.io.{InputStream, OutputStream}
import nyctaxi.contract.{StorageKey, StorageLayout}
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FileSystem, Path => HadoopPath}
import software.amazon.awssdk.auth.credentials.{AwsBasicCredentials, StaticCredentialsProvider}
import software.amazon.awssdk.core.client.config.ClientOverrideConfiguration
import software.amazon.awssdk.core.retry.RetryPolicy
import software.amazon.awssdk.http.apache.ApacheHttpClient
import software.amazon.awssdk.regions.Region
import software.amazon.awssdk.services.s3.{S3Client, S3Configuration}
import software.amazon.awssdk.services.s3.model.{CreateBucketRequest, HeadBucketRequest, S3Exception}

/** Size and modification time of one existing object. */
final case class ObjectInfo(bytes: Long, modifiedMillis: Long)

/** Failed copies must abort, never close a partial stream and accidentally commit it. */
trait ObjectWrite {
    def output: OutputStream
    def commit(): Unit
    def abort(): Unit
}

/** Object storage access shared by every RustFS writer and reader (interfaces I3 and I11, task M2.3).
  *
  * Input: bucket, endpoint, and credentials from `StorageSettings`, and object keys from `StorageLayout`.
  * Output: bucket creation, object metadata, streaming reads, and conditional creation that never overwrites.
  * Failure: storage errors propagate without SDK or S3A retries.
  *   `StorageOperations` owns retries and deadlines.
  */
trait ObjectStore extends AutoCloseable {
    def ensureBucket(): Unit
    def stat(key: StorageKey): Option[ObjectInfo]
    def open(key: StorageKey): InputStream
    def create(key: StorageKey): ObjectWrite
    override def close(): Unit = ()
}

object S3aObjectStore {
    /** Heap buffering for uploads that must not stage bytes on local disk. Parts of 8 MiB stay above the
      * 5 MiB S3A minimum, so a 60-70 MB trip file is uploaded in about nine multipart parts.
      */
    // LIMIT: one upload stream holds at most (2 active + 1 filling) blocks x 8 MiB = 24 MiB of heap.
    // Larger parts or more active blocks raise this bound against the 1 GB test and 2 GB command heaps.
    val memoryBuffering: Map[String, String] = Map(
        "fs.s3a.fast.upload.buffer" -> "array",
        "fs.s3a.multipart.size" -> "8M",
        "fs.s3a.fast.upload.active.blocks" -> "2"
    )

    /** The orchestration layer owns retries. Disable nested SDK and S3A retry loops.
      * Uploads buffer on disk unless `memoryBuffered` selects the bounded heap buffering above.
      */
    def settings(
        config: StorageSettings,
        policy: StoragePolicy = StoragePolicy(),
        memoryBuffered: Boolean = false
    ): Map[String, String] =
        if (memoryBuffered) diskBuffered(config, policy) ++ memoryBuffering else diskBuffered(config, policy)

    /** The settings `upload` has always used, with every upload part buffered on local disk. */
    private def diskBuffered(config: StorageSettings, policy: StoragePolicy): Map[String, String] = Map(
        "fs.s3a.impl" -> "org.apache.hadoop.fs.s3a.S3AFileSystem",
        "fs.s3a.endpoint" -> config.endpoint.toString,
        // LIMIT: region fixed to us-east-1, which RustFS accepts. Other AWS regions need a new setting.
        "fs.s3a.endpoint.region" -> "us-east-1",
        "fs.s3a.access.key" -> config.accessKey,
        "fs.s3a.secret.key" -> config.secretKey,
        "fs.s3a.aws.credentials.provider" -> "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
        "fs.s3a.path.style.access" -> "true",
        "fs.s3a.connection.ssl.enabled" -> (config.endpoint.getScheme == "https").toString,
        "fs.s3a.create.conditional.enabled" -> "true",
        "fs.s3a.connection.establish.timeout" -> s"${policy.connectTimeout.toMillis}ms",
        "fs.s3a.connection.timeout" -> s"${policy.operationTimeout.toMillis}ms",
        "fs.s3a.connection.request.timeout" -> s"${policy.operationTimeout.toMillis}ms",
        "fs.s3a.attempts.maximum" -> "1",
        "fs.s3a.retry.limit" -> "0",
        "fs.s3a.retry.throttle.limit" -> "0",
        "fs.s3a.input.stream.type" -> "classic",
        "fs.s3a.fast.upload.buffer" -> "disk",
        "fs.s3a.multipart.purge" -> "false"
    )

    def configuration(settings: Map[String, String]): Configuration = {
        val conf = new Configuration()
        settings.foreach { case (key, value) => conf.set(key, value) }
        conf
    }
}

/** Bucket administration uses the existing SDK. Object bytes always travel through S3A. */
final class S3aObjectStore(
    config: StorageSettings,
    policy: StoragePolicy = StoragePolicy(),
    memoryBuffered: Boolean = false
) extends ObjectStore {
    private val client = S3Client.builder().endpointOverride(config.endpoint).region(Region.US_EAST_1)
        .credentialsProvider(StaticCredentialsProvider.create(
            AwsBasicCredentials.create(config.accessKey, config.secretKey)
        ))
        .serviceConfiguration(S3Configuration.builder().pathStyleAccessEnabled(true).build())
        .httpClientBuilder(ApacheHttpClient.builder().connectionTimeout(policy.connectTimeout)
            .socketTimeout(policy.operationTimeout))
        .overrideConfiguration(ClientOverrideConfiguration.builder().apiCallTimeout(policy.operationTimeout)
            .apiCallAttemptTimeout(policy.operationTimeout)
            .retryPolicy(RetryPolicy.builder().numRetries(0).build()).build())
        .build()
    private val fs = FileSystem.newInstance(
        StorageLayout.bucketUri(config.bucket),
        S3aObjectStore.configuration(S3aObjectStore.settings(config, policy, memoryBuffered))
    )

    private def path(key: StorageKey): HadoopPath = new HadoopPath(StorageLayout.uri(config.bucket, key))

    override def ensureBucket(): Unit = {
        val head = HeadBucketRequest.builder().bucket(config.bucket).build()
        // LIMIT: a new bucket gets server defaults, without versioning or lifecycle rules.
        try client.headBucket(head)
        catch {
            case error: S3Exception if error.statusCode() == 404 =>
                try client.createBucket(CreateBucketRequest.builder().bucket(config.bucket).build())
                catch {
                    // A concurrent creator is accepted only after access to the bucket is confirmed.
                    case concurrent: S3Exception if concurrent.statusCode() == 409 => client.headBucket(head)
                }
        }
    }

    override def stat(key: StorageKey): Option[ObjectInfo] = try {
        val status = fs.getFileStatus(path(key))
        require(status.isFile, s"Object key denotes a directory: $key")
        Some(ObjectInfo(status.getLen, status.getModificationTime))
    } catch { case _: java.io.FileNotFoundException => None }

    override def open(key: StorageKey): InputStream = fs.open(path(key))

    override def create(key: StorageKey): ObjectWrite = {
        // The builder enables conditional commit, including competing writers that passed HEAD.
        val stream = fs.createFile(path(key)).overwrite(false)
            .opt("fs.s3a.create.performance", true).build()
        new ObjectWrite {
            override def output: OutputStream = stream
            override def commit(): Unit = stream.close()
            override def abort(): Unit = { stream.abort(); () }
        }
    }

    override def close(): Unit = try fs.close()
    finally client.close()
}
