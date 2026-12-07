package nyctaxi.shared

import org.apache.spark.sql.SparkSession
import org.scalatest.{BeforeAndAfterAll, Suite}

/** One small local session per suite, stopped afterwards so suites never share configuration or cache. */
trait LocalSpark extends BeforeAndAfterAll { this: Suite =>
    /** Extra session settings of one suite. */
    protected def settings: Map[String, String] = Map.empty

    protected lazy val spark: SparkSession = {
        val session = SparkSession.builder()
            .appName("ingestion-tests")
            .master("local[2]")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.shuffle.partitions", "2")
            .config("spark.driver.host", "127.0.0.1")
            .config("spark.driver.bindAddress", "127.0.0.1")
            .config(settings)
            .getOrCreate()
        session.sparkContext.setLogLevel("WARN")
        session
    }

    override protected def afterAll(): Unit = {
        spark.stop()
        super.afterAll()
    }
}
