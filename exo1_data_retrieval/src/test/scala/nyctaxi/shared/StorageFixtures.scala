package nyctaxi.shared

import java.io.{ByteArrayInputStream, ByteArrayOutputStream, InputStream}
import java.nio.file.Files
import java.time.Duration
import nyctaxi.contract.StorageKey
import org.apache.spark.sql.SparkSession
import scala.collection.mutable

/** Small fixtures exercise object storage without TLC downloads or Docker in ordinary tests. */
object StorageFixtures {
    val policy: StoragePolicy = StoragePolicy(Duration.ofSeconds(1), Duration.ofSeconds(5), 3, 1L)

    /** One uncompressed single-file Parquet fixture and its complete local decoding. */
    def parquet(rows: Long = 10L): (Array[Byte], Verification) = Fixtures.directory { root =>
        val spark = SparkSession.builder().master("local[2]").appName("publication-fixtures")
            .config("spark.ui.enabled", "false").config("spark.driver.host", "127.0.0.1")
            .config("spark.driver.bindAddress", "127.0.0.1").getOrCreate()
        val verifier = new SparkParquetVerifier("local[2]")
        try {
            spark.sparkContext.setLogLevel("ERROR")
            spark.range(rows).selectExpr("id", "concat('value-', id) as label").coalesce(1)
                .write.option("compression", "uncompressed").parquet(root.resolve("fixture").toString)
            val file = Fixtures.children(root.resolve("fixture")).find(_.toString.endsWith(".parquet")).get
            (Files.readAllBytes(file), verifier.verify(file))
        } finally { verifier.close(); spark.stop() }
    }

    /** In-memory bucket keyed by plain strings so assertions stay readable. */
    class MemoryStore extends ObjectStore {
        val entries: mutable.Map[String, Array[Byte]] = mutable.Map.empty
        val writes: mutable.ArrayBuffer[String] = mutable.ArrayBuffer.empty
        var aborts = 0
        override def ensureBucket(): Unit = ()
        override def stat(key: StorageKey): Option[ObjectInfo] =
            synchronized { entries.get(key.value).map(b => ObjectInfo(b.length, 1L)) }
        override def open(key: StorageKey): InputStream =
            synchronized { new ByteArrayInputStream(entries(key.value)) }
        override def create(key: StorageKey): ObjectWrite = new ObjectWrite {
            private val buffer = new ByteArrayOutputStream()
            override def output: ByteArrayOutputStream = buffer
            override def commit(): Unit = MemoryStore.this.synchronized {
                if (entries.contains(key.value)) throw new java.nio.file.FileAlreadyExistsException(key.value)
                entries(key.value) = buffer.toByteArray
                writes += key.value
            }
            override def abort(): Unit = MemoryStore.this.synchronized { aborts += 1 }
        }
    }
}
