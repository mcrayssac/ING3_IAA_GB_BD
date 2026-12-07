package nyctaxi.validation

import nyctaxi.contract.Month
import org.scalatest.funsuite.AnyFunSuite

class ValidationConfigSpec extends AnyFunSuite {
    test("defaults select all months on local[2], and a subset keeps its order") {
        val defaults = ValidationConfig.parse(Map.empty)
        assert(defaults.months == Month.selected && defaults.master == "local[2]")
        assert(defaults.storage.bucket == "nyc-taxi")
        assert(ValidationConfig.parse(Map("TAXI_MONTHS" -> "2026-07, 2026-05")).months ==
            Vector(Month("2026-07"), Month("2026-05")))
    }

    test("empty, unknown, malformed, and repeated months are rejected") {
        for (months <- Vector("", ",", "2026-05,", "2026-05,2026-05", "2026-08", "2026-5"))
            intercept[IllegalArgumentException](ValidationConfig.parse(Map("TAXI_MONTHS" -> months)))
    }

    test("local and standalone cluster masters are accepted, malformed masters are rejected") {
        for (master <- Vector("local", "local[4]", "local[*]", "spark://spark-master:7077"))
            assert(ValidationConfig.parse(Map("SPARK_MASTER" -> master)).master == master)
        for (master <- Vector("", "yarn", "local[0]", "local[2,3]", "spark://host", "spark://a:1,b:1"))
            intercept[IllegalArgumentException](ValidationConfig.parse(Map("SPARK_MASTER" -> master)))
    }
}
