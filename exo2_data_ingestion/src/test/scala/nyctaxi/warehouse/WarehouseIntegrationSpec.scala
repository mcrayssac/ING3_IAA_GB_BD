package nyctaxi.warehouse

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Paths}
import java.sql.{Connection, ResultSet, SQLException}
import java.time.{Instant, LocalDateTime, ZoneId, ZoneOffset}
import java.time.format.DateTimeFormatter
import java.util.TimeZone
import nyctaxi.contract.{Month, SourceSchema}
import nyctaxi.validation.{MonthValidation, TripFixtures}
import org.apache.spark.sql.{DataFrame, Row, SaveMode}
import org.apache.spark.sql.functions.{col, lit}
import org.apache.spark.sql.types._
import org.postgresql.Driver
import org.scalatest.DoNotDiscover
import org.scalatest.funsuite.AnyFunSuite
import scala.util.Using

/** Branch 2 against the `postgres` service of Docker Compose, in a disposable database that receives
  * `creation.sql` and `insertion.sql` unchanged. Explicit testOnly invocation is required, with PG_PASSWORD
  * exported. The database is created and dropped through the maintenance database `postgres`, also after a
  * failure, and `nyc_taxi` is never opened.
  */
@DoNotDiscover
class WarehouseIntegrationSpec extends AnyFunSuite with TripFixtures {
    private val database = "m43_test_" +
        DateTimeFormatter.ofPattern("yyyyMMdd'T'HHmmss'Z'").withZone(ZoneOffset.UTC).format(Instant.now()) +
        "_" + ProcessHandle.current().pid()
    private val maintenance = WarehouseSettings.parse(sys.env + ("PG_DATABASE" -> "postgres"))
    private val disposable = WarehouseSettings.parse(sys.env + ("PG_DATABASE" -> database))
    private lazy val warehouse = new PostgresWarehouse(spark, disposable)

    private val march = Month("2026-03")

    /** Time zones of the JVM and the Spark session under which every value must stay unchanged. */
    private val zones = Vector("America/New_York", "Europe/Paris")

    /** Days added to the calendar of the disposable database, so that the clock-change examples get a key. */
    private val clockChangeDays = Vector("2026-03-08", "2026-03-29", "2026-10-25", "2026-11-01")

    /** Tables and dimension rows after the setup, which no load may change. */
    private var reference = Vector.empty[String]

    override protected def beforeAll(): Unit = {
        super.beforeAll()
        require(database.startsWith("m43_test_") && maintenance.database == "postgres")
        execute(maintenance, s"""CREATE DATABASE "$database"""")
        try {
            execute(disposable, script("creation.sql"))
            execute(disposable, script("insertion.sql"))
            execute(
                disposable,
                s"""INSERT INTO dw.dim_date
                   |    (date_key, full_date, year_month, iso_day_of_week, day_name, is_weekend)
                   |SELECT to_char(day, 'YYYYMMDD')::integer, day, to_char(day, 'YYYY-MM'),
                   |    extract(isodow FROM day)::smallint,
                   |    (ARRAY['Monday', 'Tuesday', 'Wednesday', 'Thursday', 'Friday', 'Saturday', 'Sunday'])
                   |        [extract(isodow FROM day)::integer],
                   |    extract(isodow FROM day) IN (6, 7)
                   |FROM unnest(ARRAY['${clockChangeDays.mkString("', '")}']::date[]) AS days (day)
                   |""".stripMargin
            )
            reference = state()
        } catch {
            case error: Throwable =>
                drop()
                throw error
        }
    }

    override protected def afterAll(): Unit =
        try drop()
        finally super.afterAll()

    private def drop(): Unit = execute(maintenance, s"""DROP DATABASE IF EXISTS "$database" WITH (FORCE)""")

    private def script(name: String): String =
        new String(Files.readAllBytes(Paths.get("../exo3_sql_olap", name)), UTF_8)

    private def execute(target: WarehouseSettings, sql: String): Unit =
        Using.resource(new Driver().connect(target.url, target.properties))(connection =>
            Using.resource(connection.createStatement())(_.execute(sql))
        )

    private def query[A](sql: String)(read: ResultSet => A): Vector[A] =
        Using.resource(new Driver().connect(disposable.url, disposable.properties)) { connection =>
            Using.resource(connection.createStatement()) { statement =>
                val rows = statement.executeQuery(sql)
                Iterator.continually(rows).takeWhile(_.next()).map(read).toVector
            }
        }

    /** Every table outside the system schemas, then the row count and content checksum of each dimension. */
    private def state(): Vector[String] = {
        val tables = query(
            "SELECT table_schema || '.' || table_name FROM information_schema.tables " +
                "WHERE table_schema NOT IN ('pg_catalog', 'information_schema') ORDER BY 1"
        )(_.getString(1))
        val dimensions = tables.filter(name => name.startsWith("dw.") && name != "dw.fact_trip")
        tables ++ dimensions.flatMap(table =>
            query(
                s"SELECT count(*) || ' ' || md5(coalesce(string_agg(t::text, '|' ORDER BY t::text), '')) " +
                    s"FROM $table AS t"
            )(rows => s"$table ${rows.getString(1)}")
        )
    }

    /** Runs `action` with the default time zone of the JVM and the Spark session set to `zone`. */
    private def underZone[A](zone: String)(action: => A): A = {
        val jvm = TimeZone.getDefault
        val session = spark.conf.get("spark.sql.session.timeZone")
        TimeZone.setDefault(TimeZone.getTimeZone(zone))
        spark.conf.set("spark.sql.session.timeZone", zone)
        try action
        finally {
            TimeZone.setDefault(jvm)
            spark.conf.set("spark.sql.session.timeZone", session)
        }
    }

    private def times(pickup: String, dropoff: String): Seq[(String, Any)] =
        Seq("tpep_pickup_datetime" -> at(pickup), "tpep_dropoff_datetime" -> at(dropoff))

    private val flexFare: Seq[(String, Any)] =
        Seq("RatecodeID", "store_and_fwd_flag", "passenger_count", "congestion_surcharge", "Airport_fee")
            .map(_ -> null) :+ "payment_type" -> 0L

    /** June: the worked examples and the edge values of every column type. */
    private val juneRows: Seq[SourceRow] = Seq(
        ordinary(june),
        // An identical row is another trip and is kept.
        ordinary(june),
        trip(flexFare ++ times("2026-06-01T00:07:30", "2026-06-01T00:21:58") ++ Seq(
            "VendorID" -> 1,
            "PULocationID" -> 255,
            "DOLocationID" -> 79,
            "request_source" -> "HV0003"
        ): _*),
        trip("DOLocationID" -> 91, "payment_type" -> 4L, "total_amount" -> -50.9),
        trip(times("2026-05-31T23:46:19", "2026-05-31T23:52:24") :+ "PULocationID" -> 163: _*),
        trip(flexFare ++ times("2026-06-04T09:54:00", "2026-06-04T09:36:13") :+ "VendorID" -> 6: _*),
        trip(
            "VendorID" -> 3,
            "RatecodeID" -> 42L,
            "store_and_fwd_flag" -> "",
            "PULocationID" -> 999,
            "DOLocationID" -> 999,
            "payment_type" -> 9L
        ),
        trip("trip_distance" -> -2.5, "DOLocationID" -> 999),
        trip("tip_amount" -> 12.345),
        trip("trip_distance" -> 5071.01, "fare_amount" -> 1234.56, "total_amount" -> 1250.31),
        trip("trip_distance" -> 0.01, "request_source" -> null),
        trip(times("2026-04-20T08:00", "2026-04-20T08:30"): _*),
        trip(times("2026-06-15T12:34:56.789012", "2026-06-15T13:00:00.000001"): _*)
    )

    /** March: skipped and repeated hours of New York and Paris, and the bounds of the month. */
    private val marchRows: Seq[SourceRow] = Seq(
        times("2026-03-08T01:55", "2026-03-08T03:05"),
        times("2026-03-08T02:30", "2026-03-08T03:05"),
        times("2026-03-08T02:15", "2026-03-08T02:45"),
        times("2026-03-29T02:30", "2026-03-29T03:10"),
        times("2026-03-29T01:50", "2026-03-29T02:20"),
        times("2026-03-01T00:00", "2026-03-01T00:10"),
        times("2026-03-31T23:59:59.999999", "2026-04-01T00:20"),
        times("2026-11-01T01:30", "2026-11-01T01:50"),
        times("2026-10-25T02:30", "2026-10-25T02:50")
    ).map(trip(_: _*))

    /** The check of the warehouse rule, as the validation guide gives it, for one month. */
    private val readerCheck = """SELECT count(trip_id) AS trips,
        |    count(*) FILTER (
        |        WHERE pickup_date_key IS NULL
        |            AND tpep_pickup_datetime::date IN (SELECT full_date FROM dw.dim_date)
        |    ) AS trips_without_date_key
        |FROM dw.fact_trip
        |WHERE source_month = ?""".stripMargin

    private def accepted(month: Month, rows: Seq[SourceRow]): DataFrame =
        MonthValidation.adjudicate(raw(rows, SourceSchema.B), month, (1 to 265).toSet).accepted

    /** Fact rows of a month. March also holds a row whose two timestamps are NULL. */
    private def facts(month: Month): DataFrame =
        if (month == march) {
            val rows = accepted(march, marchRows)
            val first = col("tpep_pickup_datetime") === lit(at("2026-03-01T00:00"))
            val withoutTimes = rows.filter(first)
                .withColumn("tpep_pickup_datetime", lit(null).cast(TimestampNTZType))
                .withColumn("tpep_dropoff_datetime", lit(null).cast(TimestampNTZType))
                .withColumn("trip_duration_seconds", lit(null).cast(DoubleType))
            FactTrip.from(rows.union(withoutTimes), warehouse.calendar())
        } else FactTrip.from(accepted(june, juneRows), warehouse.calendar())

    /** Loads a month and returns the rows that Spark computed for it. */
    private def load(month: Month): Vector[Vector[Any]] = {
        val trips = facts(month)
        val expected = trips.collect().toVector.map(_.toSeq.toVector.map {
            case values: scala.collection.Seq[_] => values.toVector
            case value => value
        })
        assert(warehouse.replaceMonth(month, trips, expected.size.toLong) == expected.size.toLong)
        expected
    }

    /** The stored rows of a month, read through JDBC with the Java type of each Spark type. */
    private def stored(month: Month): Vector[Vector[Any]] = {
        val fields = FactTrip.schema.fields.toVector
        val columns = fields.map(_.name).mkString(", ")
        query(s"SELECT $columns FROM dw.fact_trip WHERE source_month = '$month'") { rows =>
            fields.zipWithIndex.map { case (field, index) =>
                val position = index + 1
                val value: Any = field.dataType match {
                    case IntegerType => rows.getInt(position)
                    case ShortType => rows.getShort(position)
                    case LongType => rows.getLong(position)
                    case DoubleType => rows.getDouble(position)
                    case _: DecimalType => rows.getBigDecimal(position)
                    case TimestampNTZType => rows.getObject(position, classOf[LocalDateTime])
                    case _: ArrayType => rows.getArray(position).getArray.asInstanceOf[Array[String]].toVector
                    case _ => rows.getString(position)
                }
                if (rows.wasNull()) null else value
            }
        }
    }

    private def ordered(rows: Vector[Vector[Any]]): Vector[Vector[Any]] = rows.sortBy(_.mkString("|"))

    private def ids(month: Month): Vector[Long] =
        query(s"SELECT trip_id FROM dw.fact_trip WHERE source_month = '$month' ORDER BY trip_id")(
            _.getLong(1)
        )

    private def messages(error: Throwable): String =
        Iterator.iterate(error)(_.getCause).takeWhile(_ != null).map(_.getMessage).mkString("\n")

    test("two months load with every value unchanged under New York and Paris time, clock changes included") {
        info(s"disposable database $database, calendar of ${warehouse.calendar().size} days")
        for (zone <- zones) underZone(zone) {
            info(s"JVM and Spark session time zone ${ZoneId.systemDefault()}")
            val juneExpected = load(june)
            val marchExpected = load(march)
            assert(juneExpected.size == 13 && marchExpected.size == 10)
            assert(ordered(stored(june)) == ordered(juneExpected))
            assert(ordered(stored(march)) == ordered(marchExpected))
            val clock = query(
                "SELECT tpep_pickup_datetime::text, tpep_dropoff_datetime::text, pickup_hour, " +
                    "pickup_date_key FROM dw.fact_trip WHERE source_month = '2026-03' " +
                    "ORDER BY tpep_pickup_datetime NULLS LAST"
            )(rows => (1 to 4).map(index => rows.getString(index)).mkString(" | "))
            withClue(s"$zone: ")(assert(clock == Vector(
                "2026-03-01 00:00:00 | 2026-03-01 00:10:00 | 0 | null",
                "2026-03-08 01:55:00 | 2026-03-08 03:05:00 | 1 | 20260308",
                "2026-03-08 02:15:00 | 2026-03-08 02:45:00 | 2 | 20260308",
                "2026-03-08 02:30:00 | 2026-03-08 03:05:00 | 2 | 20260308",
                "2026-03-29 01:50:00 | 2026-03-29 02:20:00 | 1 | 20260329",
                "2026-03-29 02:30:00 | 2026-03-29 03:10:00 | 2 | 20260329",
                "2026-03-31 23:59:59.999999 | 2026-04-01 00:20:00 | 23 | null",
                "2026-10-25 02:30:00 | 2026-10-25 02:50:00 | 2 | 20261025",
                "2026-11-01 01:30:00 | 2026-11-01 01:50:00 | 1 | 20261101",
                "null | null | null | null"
            )))
        }
    }

    test("Spark's own TimestampNTZ binding would move the skipped hour of each of these time zones") {
        val schema = new StructType().add("wall_clock", TimestampNTZType)
        for (zone <- zones) underZone(zone) {
            val gaps = Vector("2026-03-08T02:30", "2026-03-29T02:30").map(LocalDateTime.parse)
                .filter(time => ZoneId.of(zone).getRules.getValidOffsets(time).isEmpty)
            assert(gaps.size == 1, s"$zone has one daylight-saving gap at these times")
            try {
                spark.createDataFrame(spark.sparkContext.parallelize(gaps.map(Row(_)), 1), schema).write
                    .mode(SaveMode.ErrorIfExists)
                    .format("jdbc")
                    .options(Map(
                        "url" -> disposable.url,
                        "dbtable" -> "public.default_binding_probe",
                        "driver" -> classOf[Driver].getName,
                        "user" -> disposable.user,
                        "password" -> disposable.password
                    ))
                    .save()
                val probed =
                    query("SELECT wall_clock::text FROM public.default_binding_probe")(_.getString(1))
                val sent = gaps.map(_.toString.replace('T', ' ') + ":00")
                info(s"default binding in $zone: ${sent.mkString} stored as ${probed.mkString}")
                assert(probed.size == 1 && probed != sent)
            } finally execute(disposable, "DROP TABLE IF EXISTS public.default_binding_probe")
        }
    }

    test("a replay replaces its month only: same values, new trip_id values, and no duplicate") {
        val juneExpected = load(june)
        load(march)
        val marchIds = ids(march)
        val marchRows = stored(march)
        val juneIds = ids(june)
        assert(ordered(load(june)) == ordered(juneExpected))
        val replayed = ids(june)
        assert(replayed.size == juneIds.size && replayed.min > juneIds.max)
        assert(ids(march) == marchIds && stored(march) == marchRows)
        assert(ordered(stored(june)) == ordered(juneExpected))
        val total = query("SELECT count(*) FROM dw.fact_trip")(_.getLong(1))
        assert(total == Vector(juneIds.size + marchIds.size))
    }

    test("a foreign key violation fails the load, leaves the other month alone, and a replay restores it") {
        val juneExpected = load(june)
        load(march)
        val marchIds = ids(march)
        val trips = facts(june)
        val broken = trips.union(trips.limit(1).withColumn("vendor_id", lit(5)))
        val error = intercept[Exception](warehouse.replaceMonth(june, broken, juneExpected.size + 1L))
        info(messages(error).linesIterator.find(_.contains("fk_fact_trip_vendor_id")).getOrElse(""))
        assert(messages(error).contains("fk_fact_trip_vendor_id"))
        assert(!messages(error).contains(disposable.password))
        assert(ids(june).size <= juneExpected.size && ids(march) == marchIds)
        assert(ordered(load(june)) == ordered(juneExpected))
        assert(ids(june).size == juneExpected.size && ids(march) == marchIds)
        assert(ordered(stored(june)) == ordered(juneExpected))
    }

    test("the checks after the inserts reject a wrong count and a missing calendar key") {
        val juneExpected = load(june)
        val rows = juneExpected.size.toLong
        val count = intercept[IllegalArgumentException](warehouse.replaceMonth(june, facts(june), rows + 1))
        assert(count.getMessage.endsWith(s"dw.fact_trip holds $rows rows of 2026-06 instead of ${rows + 1}"))
        val withoutKeys = FactTrip.from(accepted(june, juneRows), Set.empty)
        val keys = intercept[IllegalArgumentException](warehouse.replaceMonth(june, withoutKeys, rows))
        val missing = rows - 1
        assert(keys.getMessage.endsWith(s"holds $missing rows of 2026-06 without their calendar key"))
        assert(ordered(load(june)) == ordered(juneExpected))
    }

    test("the reader check reads one snapshot and refuses a right count without its date keys") {
        Using.resource(new Driver().connect(disposable.url, disposable.properties)) { reader =>
            reader.setAutoCommit(false)
            reader.setTransactionIsolation(Connection.TRANSACTION_REPEATABLE_READ)
            reader.setReadOnly(true)
            def check(): (Long, Long) = Using.resource(reader.prepareStatement(readerCheck)) { statement =>
                statement.setString(1, june.value)
                val result = statement.executeQuery()
                result.next()
                (result.getLong(1), result.getLong(2))
            }
            val rows = load(june).size.toLong
            assert(check() == (rows, 0L))
            reader.commit()
            val withoutKeys = FactTrip.from(accepted(june, juneRows), Set.empty)
            intercept[IllegalArgumentException](warehouse.replaceMonth(june, withoutKeys, rows))
            val (count, missing) = check()
            reader.commit()
            info(s"after a load without date keys: $count rows, $missing without their date key")
            assert(count == rows && missing == rows - 1)
            load(june)
            assert(check() == (rows, 0L))
            execute(disposable, s"DELETE FROM dw.fact_trip WHERE source_month = '$june'")
            assert(check() == (rows, 0L))
            reader.commit()
            assert(check() == (0L, 0L))
            reader.commit()
        }
        load(june)
    }

    test("a stopped server, a wrong password, or a missing schema fails the calendar read") {
        val closed = disposable.copy(port = 1)
        val stopped = intercept[SQLException](new PostgresWarehouse(spark, closed).calendar())
        val wrong = disposable.copy(password = disposable.password + "-wrong")
        val denied = intercept[SQLException](new PostgresWarehouse(spark, wrong).calendar())
        val missing = disposable.copy(schema = "missing_schema")
        val absent = intercept[SQLException](new PostgresWarehouse(spark, missing).calendar())
        for (error <- Vector(stopped, denied, absent)) info(error.getMessage.linesIterator.next())
        assert(stopped.getMessage.contains("refused"))
        assert(absent.getMessage.contains("missing_schema.fact_trip"))
        assert(denied.getMessage.contains("password authentication failed"))
        for (error <- Vector(stopped, denied, absent)) assert(!messages(error).contains(disposable.password))
        assert(warehouse.calendar().size == 92 + clockChangeDays.size)
    }

    test("the loads changed no table and no dimension member") {
        val current = state()
        current.foreach(line => info(line))
        assert(reference.nonEmpty && current == reference)
    }
}
