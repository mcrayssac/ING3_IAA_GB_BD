package nyctaxi.validation

import nyctaxi.contract.{PublishedRow, SourceSchema}
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.types._
import org.apache.spark.storage.StorageLevel
import org.scalatest.funsuite.AnyFunSuite

class AdjudicatedMonthSpec extends AnyFunSuite with TripFixtures {
    private val unusable = only("VendorID" -> 2, "trip_distance" -> -1.0, "DOLocationID" -> 999)

    test("both views have their exact schema for both source variants") {
        for ((month, variant) <- Seq(may -> SourceSchema.A, june -> SourceSchema.B)) withClue(variant.name) {
            val adjudicated =
                MonthValidation.adjudicate(raw(Seq(ordinary(month), unusable), variant), month, locationIds)
            assert(adjudicated.accepted.schema == PublishedRow.schema)
            assert(adjudicated.accepted.collect().map(_.length).toSeq == Seq(24))
            // A rejected May row keeps its 20 source columns and gains no request_source.
            assert(adjudicated.rejected.schema == StructType(variant.schema.fields ++ Seq(
                StructField("source_month", StringType, nullable = false),
                StructField(
                    "rejection_reasons",
                    ArrayType(StringType, containsNull = false),
                    nullable = false
                )
            )))
        }
    }

    test("a rejected row keeps its source values in the column order of its file") {
        val reversed = StructType(SourceSchema.B.schema.reverse)
        val source = raw(Seq(trip(), unusable)).select(reversed.fieldNames.toSeq.map(col): _*)
        val rejected = MonthValidation.adjudicate(source, june, locationIds).rejected
        assert(rejected.columns.toSeq ==
            reversed.fieldNames.toSeq ++ Seq("source_month", "rejection_reasons"))
        val Array(row) = rejected.collect()
        assert(row.getAs[Double]("trip_distance") == -1.0 && row.getAs[Int]("DOLocationID") == 999)
        assert(row.getAs[Int]("VendorID") == 2 && row.isNullAt(row.fieldIndex("total_amount")))
        assert(row.getAs[String]("source_month") == "2026-06")
        assert(row.getSeq[String](row.fieldIndex("rejection_reasons")) == Seq(
            "negative:trip_distance",
            "no_usable_trip_information",
            "unrecognized_zone:DOLocationID"
        ))
    }

    test("every consumer reads one evaluation of the raw month, released afterwards") {
        val reads = spark.sparkContext.longAccumulator("raw rows read")
        val input = raw(Seq(trip(), unusable, trip("payment_type" -> 2L)))
        val counted = spark.createDataFrame(input.rdd.map { row => reads.add(1L); row }, input.schema)
        val month = MonthValidation.adjudicate(counted, june, locationIds)
        val result = month.persisted { persisted =>
            assert(persisted.rows.storageLevel == StorageLevel.MEMORY_AND_DISK)
            val summary = MonthSummary.of(persisted)
            (summary.rows, persisted.accepted.collect().length, persisted.rejected.collect().length)
        }
        assert(result == ((RowCounts(3L, 2L, 1L), 2, 1)))
        assert(reads.value == 3L)
        assert(month.rows.storageLevel == StorageLevel.NONE)
    }

    test("a failing consumer still releases the persisted month") {
        val month = adjudicate(trip())
        intercept[IllegalStateException](month.persisted { persisted =>
            persisted.accepted.collect()
            throw new IllegalStateException("Consumer failed")
        })
        assert(month.rows.storageLevel == StorageLevel.NONE)
        assert(spark.sparkContext.getPersistentRDDs.isEmpty)
    }

    test("an interruption cancels the running evaluation instead of waiting for it") {
        val input = raw(Seq.fill(200)(trip()))
        // Two partitions of 100 slow rows would need 10 seconds.
        val slow = spark.createDataFrame(input.rdd.map { row => Thread.sleep(100); row }, input.schema)
        val month = MonthValidation.adjudicate(slow, june, locationIds)
        val target = Thread.currentThread()
        val signal = new Thread(() => { Thread.sleep(1500); target.interrupt() })
        val started = System.nanoTime()
        signal.start()
        intercept[InterruptedException](month.persisted(MonthSummary.of))
        assert((System.nanoTime() - started) / 1e9 < 5.0)
        assert(month.rows.storageLevel == StorageLevel.NONE)
    }
}
