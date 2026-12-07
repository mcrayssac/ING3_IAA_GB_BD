package nyctaxi.shared

import java.net.URI

/** Validated S3 endpoint, credentials, and bucket of the project lake (interfaces I4, I5, and I11).
  *
  * Input: the merged environment and overrides as a map, read through `S3_*` names.
  * Output: an HTTP(S) origin, non-blank access and secret keys, and a valid bucket name.
  * Failure: `IllegalArgumentException` naming the invalid setting, before any storage access.
  *   Credentials never appear in `toString` or in validation messages.
  */
final case class StorageSettings(endpoint: URI, accessKey: String, secretKey: String, bucket: String) {
    override def toString: String = s"StorageSettings($endpoint,$bucket)"

    /** Removes both credentials from a message before it is printed or logged. */
    def redact(message: String): String =
        Vector(accessKey, secretKey).filter(_.nonEmpty)
            .foldLeft(message)((text, key) => text.replace(key, "[redacted]"))

    /** Hadoop S3A settings of the driver and the executors. They override the mounted `spark-defaults.conf`,
      * so the command behaves the same under sbt and `spark-submit`.
      */
    def hadoop: Map[String, String] = Map(
        "fs.s3a.impl" -> "org.apache.hadoop.fs.s3a.S3AFileSystem",
        "fs.s3a.endpoint" -> endpoint.toString,
        // LIMIT: region fixed to us-east-1, which RustFS accepts. Other AWS regions need a new setting.
        "fs.s3a.endpoint.region" -> "us-east-1",
        "fs.s3a.access.key" -> accessKey,
        "fs.s3a.secret.key" -> secretKey,
        "fs.s3a.aws.credentials.provider" -> "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
        "fs.s3a.path.style.access" -> "true",
        "fs.s3a.connection.ssl.enabled" -> (endpoint.getScheme == "https").toString,
        "fs.s3a.connection.establish.timeout" -> "30s",
        "fs.s3a.connection.timeout" -> "5m",
        "fs.s3a.connection.request.timeout" -> "5m",
        // LIMIT: as in exo1, S3A never retries and the SDK retries a request once. A longer storage error
        // fails the month, and replaying the month is the retry. A cluster also retries failed Spark tasks.
        "fs.s3a.attempts.maximum" -> "1",
        "fs.s3a.retry.limit" -> "0",
        "fs.s3a.retry.throttle.limit" -> "0",
        "fs.s3a.input.stream.type" -> "classic",
        "fs.s3a.multipart.purge" -> "false"
    )
}

object StorageSettings {
    /** Reads S3_ENDPOINT, S3_ACCESS_KEY, S3_SECRET_KEY, and S3_BUCKET, with local RustFS defaults. */
    def parse(values: Map[String, String]): StorageSettings = {
        val (access, secret) = credentials(values)
        StorageSettings(endpoint(values), access, secret, bucket(values))
    }

    /** Accepts only an HTTP(S) origin, so credentials can never travel inside the URI. */
    private def endpoint(values: Map[String, String]): URI = {
        // A syntax error would echo the raw value, which may hold credentials, so it gets the same message.
        val uri = try URI.create(values.getOrElse("S3_ENDPOINT", "http://localhost:9000"))
        catch { case _: IllegalArgumentException => null }
        require(
            uri != null && Set("http", "https").contains(uri.getScheme) && uri.getHost != null &&
                uri.getUserInfo == null && uri.getQuery == null && uri.getFragment == null &&
                Set("", "/").contains(Option(uri.getPath).getOrElse("")),
            "S3_ENDPOINT must be an HTTP(S) origin without credentials"
        )
        uri
    }

    /** Reads the access and secret keys, rejecting blank values. */
    private def credentials(values: Map[String, String]): (String, String) = {
        // LIMIT: the documented development credentials are the default. Shared RustFS must set both keys.
        val access = values.getOrElse("S3_ACCESS_KEY", "rustfsadmin")
        val secret = values.getOrElse("S3_SECRET_KEY", "rustfsadmin")
        require(access.trim.nonEmpty && secret.trim.nonEmpty, "S3 credentials must not be empty")
        (access, secret)
    }

    /** Applies the S3 bucket naming rules, including the IP-address and dot-dash exclusions. */
    private def bucket(values: Map[String, String]): String = {
        val name = values.getOrElse("S3_BUCKET", "nyc-taxi")
        require(
            name.matches("[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]") && !name.contains("..") &&
                !name.contains(".-") && !name.contains("-.") && !name.matches("[0-9]+(?:\\.[0-9]+){3}"),
            "Invalid S3_BUCKET"
        )
        name
    }
}
