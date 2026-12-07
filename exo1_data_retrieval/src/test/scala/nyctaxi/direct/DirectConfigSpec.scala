package nyctaxi.direct

import nyctaxi.contract.Month
import org.scalatest.funsuite.AnyFunSuite

/** The direct command shares month validation with retrieve and upload but also accepts a cluster master. */
class DirectConfigSpec extends AnyFunSuite {
    test("defaults select all months on local[2] and the local RustFS bucket") {
        val defaults = DirectConfig.parse(Map.empty)
        assert(defaults.months == Month.selected && defaults.master == "local[2]")
        assert(defaults.storage.bucket == "nyc-taxi" &&
            defaults.storage.endpoint.toString == "http://localhost:9000")
        val subset = DirectConfig.parse(Map("TAXI_MONTHS" -> "2026-07,2026-05", "RAW_DIR" -> ""))
        assert(subset.months == Vector(Month("2026-07"), Month("2026-05")))
    }

    test("local and standalone cluster masters are accepted, malformed masters are rejected") {
        val accepted = Vector(
            "local",
            "local[4]",
            "local[*]",
            "spark://spark-master:7077",
            "spark://10.0.0.5:7077",
            "spark://host:65535"
        )
        for (master <- accepted)
            assert(DirectConfig.parse(Map("SPARK_MASTER" -> master), submitted = true).master == master)
        val rejected = Vector("", "yarn", "local[0]", "spark://", "spark://host", "spark://host:port")
        val malformed =
            Vector("spark://a:7077,b:7077", "spark://-host:7077", "http://host:7077", "spark://host:65536")
        for (master <- rejected ++ malformed) intercept[IllegalArgumentException](
            DirectConfig.parse(Map("SPARK_MASTER" -> master), submitted = true)
        )
    }

    test("a cluster master outside spark-submit is rejected before any network access") {
        assert(!DirectConfig.launchedBySparkSubmit)
        val error = intercept[IllegalArgumentException](
            DirectConfig.parse(Map("SPARK_MASTER" -> "spark://localhost:7077"))
        )
        assert(error.getMessage.contains("requires spark-submit inside the Compose network"))
        assert(DirectConfig.parse(Map("SPARK_MASTER" -> "local[2]")).master == "local[2]")
    }

    test("invalid months and storage settings are rejected without echoing credentials") {
        for (months <- Vector("", "2026-05,", "2026-05,2026-05", "2026-08", "2026-5"))
            intercept[IllegalArgumentException](DirectConfig.parse(Map("TAXI_MONTHS" -> months)))
        val secret = "direct-secret-value"
        for (
            values <- Vector(
                Map("S3_ENDPOINT" -> s"http://$secret@localhost:9000"),
                Map("S3_ENDPOINT" -> s"http://$secret@bad host"),
                Map("S3_BUCKET" -> "Bad_Bucket"),
                Map("S3_SECRET_KEY" -> " ")
            )
        ) {
            val error = intercept[IllegalArgumentException](DirectConfig.parse(values))
            assert(!error.getMessage.contains(secret))
        }
        val config = DirectConfig.parse(Map("S3_ACCESS_KEY" -> secret, "S3_SECRET_KEY" -> secret))
        assert(!config.toString.contains(secret) && !config.redact(s"failed with $secret").contains(secret))
    }
}
