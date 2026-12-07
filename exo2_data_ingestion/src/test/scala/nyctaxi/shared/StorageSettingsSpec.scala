package nyctaxi.shared

import org.scalatest.funsuite.AnyFunSuite

class StorageSettingsSpec extends AnyFunSuite {
    private val secret = "storage-secret-value"

    test("defaults address the local RustFS with path-style access and without SSL") {
        val defaults = StorageSettings.parse(Map.empty)
        assert(defaults.endpoint.toString == "http://localhost:9000" && defaults.bucket == "nyc-taxi")
        assert(defaults.hadoop("fs.s3a.path.style.access") == "true")
        assert(defaults.hadoop("fs.s3a.connection.ssl.enabled") == "false")
        val secure = StorageSettings.parse(Map("S3_ENDPOINT" -> "https://storage.example.org"))
        assert(secure.hadoop("fs.s3a.connection.ssl.enabled") == "true")
    }

    test("invalid settings are rejected without echoing credentials") {
        for (
            values <- Vector(
                Map("S3_ENDPOINT" -> s"http://$secret@localhost:9000"),
                Map("S3_ENDPOINT" -> s"http://$secret@bad host"),
                Map("S3_ENDPOINT" -> "s3a://nyc-taxi"),
                Map("S3_BUCKET" -> "Bad_Bucket"),
                Map("S3_SECRET_KEY" -> " ")
            )
        ) {
            val error = intercept[IllegalArgumentException](StorageSettings.parse(values))
            assert(!error.getMessage.contains(secret))
        }
    }

    test("credentials reach Hadoop but never a printed setting or a redacted message") {
        val settings = StorageSettings.parse(Map("S3_ACCESS_KEY" -> "access", "S3_SECRET_KEY" -> secret))
        assert(settings.hadoop("fs.s3a.secret.key") == secret && !settings.toString.contains(secret))
        assert(settings.redact(s"denied for access with $secret") == "denied for [redacted] with [redacted]")
    }
}
