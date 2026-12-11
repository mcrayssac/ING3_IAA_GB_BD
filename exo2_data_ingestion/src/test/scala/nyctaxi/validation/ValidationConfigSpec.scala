package nyctaxi.validation

import nyctaxi.contract.Month
import nyctaxi.warehouse.WarehouseSettings
import org.scalatest.funsuite.AnyFunSuite

class ValidationConfigSpec extends AnyFunSuite {
    test("defaults select all months on local[2], and a subset keeps its order") {
        val defaults = ValidationConfig.parse(Map.empty)
        assert(defaults.months == Month.selected && defaults.master == "local[2]")
        assert(defaults.storage.bucket == "nyc-taxi" && !defaults.publishCleaned)
        assert(!defaults.loadWarehouse && defaults.warehouse.isEmpty)
        assert(ValidationConfig.parse(Map("TAXI_MONTHS" -> "2026-07, 2026-05")).months ==
            Vector(Month("2026-07"), Month("2026-05")))
    }

    test("empty, unknown, malformed, and repeated months are rejected") {
        for (months <- Vector("", ",", "2026-05,", "2026-05,2026-05", "2026-08", "2026-5"))
            intercept[IllegalArgumentException](ValidationConfig.parse(Map("TAXI_MONTHS" -> months)))
    }

    test("local and standalone cluster masters are accepted, malformed masters are rejected") {
        val local = Vector("local", "local[4]", "local[*]")
        for (master <- local ++ Vector("spark://spark-master:7077", "spark://host:65535"))
            assert(ValidationConfig.parse(Map("SPARK_MASTER" -> master), submitted = true).master == master)
        val rejected = Vector("", "yarn", "local[0]", "local[2,3]", "spark://host", "spark://a:1,b:1")
        for (master <- rejected :+ "spark://host:65536") intercept[IllegalArgumentException](
            ValidationConfig.parse(Map("SPARK_MASTER" -> master), submitted = true)
        )
    }

    test("a cluster master outside spark-submit is rejected before any storage access") {
        assert(!ValidationConfig.launchedBySparkSubmit)
        val error = intercept[IllegalArgumentException](
            ValidationConfig.parse(Map("SPARK_MASTER" -> "spark://localhost:7077"))
        )
        assert(error.getMessage.contains("requires spark-submit inside the Compose network"))
        assert(ValidationConfig.parse(Map("SPARK_MASTER" -> "local[2]")).master == "local[2]")
    }

    test("the warehouse settings enable the load, and no setting or message reveals a credential") {
        val password = "config-password-value"
        val secret = "storage-secret-value"
        val storageOnly = ValidationConfig.parse(Map("S3_SECRET_KEY" -> secret))
        assert(storageOnly.redact(s"denied: $password, $secret") == s"denied: $password, [redacted]")
        val warehouse = WarehouseSettings.parse(Map("PG_PASSWORD" -> password))
        val config = storageOnly.copy(warehouse = Some(warehouse))
        assert(config.loadWarehouse && !config.toString.contains(password))
        assert(!config.toString.contains(secret))
        assert(config.redact(s"denied: $password, $secret") == "denied: [redacted], [redacted]")
    }
}
