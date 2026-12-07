package nyctaxi.shared

import org.apache.spark.sql.SparkSession

/** Spark session of one command run, on a local master or on the standalone cluster.
  *
  * Input: a validated master and the Hadoop settings of the lake.
  * Output: a session whose driver and executors share these settings. The caller stops it with `stop`.
  * Failure: an unreachable cluster throws when the context starts.
  */
object SparkSessions {
    /** Opens the session. Corrupt or missing files always fail a read instead of being skipped. */
    def open(name: String, master: String, hadoop: Map[String, String]): SparkSession = {
        val builder = SparkSession.builder().appName(name).master(master)
            .config("spark.ui.enabled", "false")
            .config("spark.sql.files.ignoreCorruptFiles", "false")
            .config("spark.sql.files.ignoreMissingFiles", "false")
        // A local driver stays on loopback. A cluster driver keeps Spark's defaults so workers can reach it.
        if (master.startsWith("local"))
            builder.config("spark.driver.host", "127.0.0.1").config("spark.driver.bindAddress", "127.0.0.1")
        hadoop.foreach { case (key, value) => builder.config("spark.hadoop." + key, value) }
        val session = builder.getOrCreate()
        session.sparkContext.setLogLevel("WARN")
        session
    }

    /** Stops a session at the end of a run. An interruption must not replace the report of that run, so a
      * pending one is cleared, and one that arrives while Spark stops is ignored.
      */
    def stop(session: SparkSession): Unit = {
        Thread.interrupted()
        try session.stop()
        catch { case _: InterruptedException => () }
    }
}
