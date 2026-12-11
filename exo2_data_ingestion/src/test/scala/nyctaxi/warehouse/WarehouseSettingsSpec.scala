package nyctaxi.warehouse

import org.scalatest.funsuite.AnyFunSuite

class WarehouseSettingsSpec extends AnyFunSuite {
    private val password = "warehouse-password-value"
    private val pg = Map("PG_PASSWORD" -> password)

    test("defaults address the local warehouse, and the URL holds no credential") {
        val defaults = WarehouseSettings.parse(pg)
        assert(defaults == WarehouseSettings("localhost", 5432, "nyc_taxi", "nyc_taxi", password, "dw"))
        assert(defaults.url == "jdbc:postgresql://localhost:5432/nyc_taxi")
        assert(defaults.table("fact_trip") == "dw.fact_trip")
        val cluster = WarehouseSettings.parse(pg ++ Map("PG_HOST" -> "postgres", "PG_PORT" -> "6543"))
        assert(cluster.url == "jdbc:postgresql://postgres:6543/nyc_taxi")
    }

    test("a missing or blank password is rejected, because no default exists") {
        for (blank <- Vector(None, Some(""), Some("  "))) {
            val values = blank.map("PG_PASSWORD" -> _).toMap
            val error = intercept[IllegalArgumentException](WarehouseSettings.parse(values))
            assert(error.getMessage.endsWith("PG_PASSWORD must be set. The command does not load .env"))
        }
    }

    test("invalid settings are rejected without echoing them or the password") {
        val invalid = Vector(
            "PG_HOST" -> "",
            "PG_HOST" -> s"$password@localhost",
            "PG_HOST" -> "localhost:5432",
            "PG_HOST" -> "local host",
            "PG_PORT" -> "0",
            "PG_PORT" -> "65536",
            "PG_PORT" -> "05432",
            "PG_PORT" -> "port",
            "PG_DATABASE" -> "",
            "PG_DATABASE" -> s"nyc_taxi?password=$password",
            "PG_DATABASE" -> "nyc-taxi",
            "PG_DATABASE" -> "1nyc",
            "PG_USER" -> " ",
            "PG_SCHEMA" -> "",
            "PG_SCHEMA" -> "DW",
            "PG_SCHEMA" -> "1dw",
            "PG_SCHEMA" -> "dw.x",
            "PG_SCHEMA" -> s"dw;$password"
        )
        for ((name, value) <- invalid) {
            val error = intercept[IllegalArgumentException](WarehouseSettings.parse(pg + (name -> value)))
            assert(error.getMessage.contains(name), s"$name=$value")
            assert(!error.getMessage.contains(password))
            assert(value.trim.isEmpty || !error.getMessage.contains(value), s"$name=$value")
        }
    }

    test("the password reaches the connection properties but never a printed setting") {
        val settings = WarehouseSettings.parse(pg + ("PG_USER" -> "loader"))
        assert(settings.properties.getProperty("user") == "loader")
        assert(settings.properties.getProperty("password") == password)
        assert(!settings.toString.contains(password) && !settings.url.contains(password))
        assert(settings.redact(s"FATAL: $password rejected") == "FATAL: [redacted] rejected")
    }
}
