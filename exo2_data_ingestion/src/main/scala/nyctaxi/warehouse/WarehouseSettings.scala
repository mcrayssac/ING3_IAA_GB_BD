package nyctaxi.warehouse

import java.util.Properties

/** Validated connection settings of the PostgreSQL warehouse (interface I7, task M4.3).
  *
  * Input: the process environment as a map, read through `PG_*` names.
  * Output: a JDBC URL without credentials, the user and password as connection properties, and the schema.
  * Failure: `IllegalArgumentException` naming the invalid setting, before any database access.
  *   The password never appears in `toString`, in the URL, or in validation messages.
  */
final case class WarehouseSettings(
    host: String,
    port: Int,
    database: String,
    user: String,
    password: String,
    schema: String
) {
    /** The URL of the configuration table. Credentials travel only as connection properties. */
    def url: String = s"jdbc:postgresql://$host:$port/$database"

    override def toString: String = s"WarehouseSettings($url,$user,$schema)"

    /** Removes the password from a message before it is printed or logged. */
    def redact(message: String): String = message.replace(password, "[redacted]")

    /** Credentials of every connection, opened by the driver or by an executor. */
    def properties: Properties = {
        val properties = new Properties()
        properties.setProperty("user", user)
        properties.setProperty("password", password)
        properties
    }

    /** A table of the validated schema, which can be written into SQL text as it is. */
    def table(name: String): String = s"$schema.$name"
}

object WarehouseSettings {
    // LIMIT: IPv6 literals are not accepted. The local and cluster profiles use a host name.
    private val hostName = "[A-Za-z0-9](?:[A-Za-z0-9.-]*[A-Za-z0-9])?"

    /** Reads PG_HOST, PG_PORT, PG_DATABASE, PG_USER, PG_PASSWORD, and PG_SCHEMA, with the local defaults of
      * the configuration table. PG_PASSWORD has no default.
      */
    def parse(values: Map[String, String]): WarehouseSettings = {
        val host = values.getOrElse("PG_HOST", "localhost")
        require(host.matches(hostName), "PG_HOST must be a host name or an IPv4 address")
        val port = values.getOrElse("PG_PORT", "5432")
        require(port.matches("[1-9][0-9]{0,4}") && port.toInt <= 65535, "PG_PORT must be between 1 and 65535")
        // The database name is part of the URL, so it must not be able to add URL parameters.
        val database = values.getOrElse("PG_DATABASE", "nyc_taxi")
        require(
            database.matches("[A-Za-z_][A-Za-z0-9_]{0,62}"),
            "PG_DATABASE must hold only letters, digits, and underscores"
        )
        val user = values.getOrElse("PG_USER", "nyc_taxi")
        require(user.trim.nonEmpty, "PG_USER must not be empty")
        val password = values.getOrElse("PG_PASSWORD", "")
        require(password.trim.nonEmpty, "PG_PASSWORD must be set. The command does not load .env")
        // The schema is written into SQL text, so only a lowercase unquoted identifier is accepted.
        val schema = values.getOrElse("PG_SCHEMA", "dw")
        require(schema.matches("[a-z_][a-z0-9_]{0,62}"), "PG_SCHEMA must be a lowercase unquoted identifier")
        WarehouseSettings(host, port.toInt, database, user, password, schema)
    }
}
