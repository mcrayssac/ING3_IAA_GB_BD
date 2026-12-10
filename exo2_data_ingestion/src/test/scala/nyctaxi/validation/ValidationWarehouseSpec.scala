package nyctaxi.validation

import java.sql.SQLException
import java.time.LocalDateTime
import nyctaxi.contract.{Month, StorageLayout}
import org.scalatest.funsuite.AnyFunSuite

/** Branch 2 inside the validation flow, with a warehouse held in memory: when it runs, where it runs among
  * the publication steps, and what its failures and interruptions leave.
  */
class ValidationWarehouseSpec extends AnyFunSuite with LakeFixtures {
    private val replay = "no summary, no valid result, replay the month"

    private def markers(month: Month): Set[String] =
        Set(StorageLayout.validationSummary(month).value, StorageLayout.publicationReceipt(month).value)

    test("without --load-warehouse, the warehouse is never read or written, and the lines are unchanged") {
        val lake = new LocalLake(may -> Seq(ordinary(may), unusable), june -> Seq(ordinary(june)))
        val validated = lake.run(may)
        val published = lake.publish(june)
        assert(validated.success && published.success && lake.warehouse.calls.isEmpty)
        assert(validated.results.head.toString == "2026-05: OK read 2, accepted 1, rejected 1, summary " +
            StorageLayout.validationSummary(may))
        assert(published.results.head.toString == "2026-06: OK read 1, accepted 1, rejected 0, " +
            s"summary ${StorageLayout.validationSummary(june)}, " +
            s"publication ${StorageLayout.publicationReceipt(june)}")
    }

    test("the calendar is read once, and each month is loaded after both partitions, before the markers") {
        val lake =
            new LocalLake(may -> Seq(ordinary(may), unusable, ordinary(may)), june -> Seq(ordinary(june)))
        assert(lake.publish(may, june).success)
        var atLoad = Map.empty[Month, (Map[String, String], Boolean, Boolean)]
        lake.warehouse.onReplace = month => atLoad += month ->
            ((lake.outputs(month), lake.summary(month).isEmpty, lake.receipt(month).isEmpty))
        val report = lake.publishAndLoad(may, june)
        assert(report.success)
        assert(lake.warehouse.calls == Vector("calendar", "replace 2026-05", "replace 2026-06"))
        for (month <- Vector(may, june)) withClue(s"$month: ") {
            val (outputs, withoutSummary, withoutReceipt) = atLoad(month)
            // Both partitions are already replaced and verified, and both old markers are withdrawn.
            assert(withoutSummary && withoutReceipt)
            assert(outputs == lake.outputs(month) -- markers(month))
            assert(lake.summary(month).nonEmpty && lake.receipt(month).nonEmpty)
        }
        assert(report.results.map(_.toString).head == "2026-05: OK read 3, accepted 2, rejected 1, " +
            s"summary ${StorageLayout.validationSummary(may)}, " +
            s"publication ${StorageLayout.publicationReceipt(may)}, fact_trip rows 2")
        val rows = lake.warehouse.loaded(may)
        assert(rows.size == lake.summary(may).get.path("rows").path("accepted").asLong())
        val row = rows.head
        assert(row.getAs[Int]("vendor_id") == 2 && row.isNullAt(row.fieldIndex("vendor_id_unrecognized")))
        assert(row.getAs[LocalDateTime]("tpep_pickup_datetime") == at("2026-05-10T10:00"))
        assert(row.getAs[Int]("pickup_date_key") == 20260510 && row.getAs[Short]("pickup_hour") == 10)
        assert(row.getSeq[String](row.fieldIndex("quality_flags")).isEmpty)
        assert(row.getAs[String]("source_month") == "2026-05")
    }

    test("the load runs without --publish-cleaned too, and then leaves nyc_cleaned/ and the receipts alone") {
        val lake = new LocalLake(may -> Seq(ordinary(may)), june -> Seq(ordinary(june), unusable))
        assert(lake.publish(may).success)
        val published = lake.outputs(may)
        val report = lake.load(june, may)
        assert(report.results.map(_.toString).head == "2026-06: OK read 2, accepted 1, rejected 1, summary " +
            s"${StorageLayout.validationSummary(june)}, fact_trip rows 1")
        assert(lake.receipt(may).nonEmpty && lake.receipt(june).isEmpty)
        assert(lake.outputs(may).filter(_._1.startsWith("nyc_cleaned/")) ==
            published.filter(_._1.startsWith("nyc_cleaned/")))
        assert(lake.warehouse.loaded.keySet == Set(may, june))
    }

    test("a failed load leaves its month without markers, the other months run, and a replay repairs") {
        val lake = new LocalLake(may -> Seq(ordinary(may)), june -> Seq(ordinary(june), unusable))
        assert(lake.publishAndLoad(may, june).success)
        val witness = lake.outputs(may)
        val loadedMay = lake.warehouse.loaded(may)
        lake.warehouse.onReplace = month =>
            if (month == june) throw new SQLException("Injected warehouse failure")
        val report = lake.publishAndLoad(june, may)
        assert(report.results.map(_.toString).head == "2026-06: FAILED Injected warehouse failure")
        assert(report.results.map(_.status) == Vector("FAILED", "OK"))
        assert(lake.summary(june).isEmpty && lake.receipt(june).isEmpty)
        assert(!lake.warehouse.loaded.contains(june))
        // May was replayed in the same run, so its files have new names but the same shape and rows.
        assert(lake.outputs(may).size == witness.size)
        assert(lake.summary(may).nonEmpty && lake.receipt(may).nonEmpty)
        assert(lake.warehouse.loaded(may) == loadedMay)
        // Validating again restores the summary only. The warehouse and the receipt need their flags.
        lake.warehouse.onReplace = _ => ()
        assert(lake.run(june).success && lake.receipt(june).isEmpty && !lake.warehouse.loaded.contains(june))
        assert(lake.publishAndLoad(june).success)
        assert(lake.summary(june).nonEmpty && lake.receipt(june).nonEmpty)
        assert(lake.warehouse.loaded(june).size == 1)
    }

    test("an unreadable or empty calendar blocks every month before any object or row changes") {
        val causes = Vector(
            new SQLException("Connection to localhost:5432 refused"),
            new IllegalArgumentException("dw.dim_date is empty. Run exo3_sql_olap/insertion.sql first")
        )
        for (cause <- causes) withClue(s"${cause.getMessage}: ") {
            val lake = new LocalLake(may -> Seq(ordinary(may), unusable), june -> Seq(ordinary(june)))
            assert(lake.publish(may, june).success)
            val before = lake.snapshot
            lake.warehouse.unreachable = Some(cause)
            val report = lake.publishAndLoad(may, june)
            assert(report.results.map(_.toString) ==
                Vector(may, june).map(month => s"$month: BLOCKED Warehouse not ready: ${cause.getMessage}"))
            assert(lake.snapshot == before && lake.warehouse.calls == Vector("calendar"))
        }
    }

    test("a blocked month never reaches the warehouse") {
        val lake = new LocalLake(may -> Seq(ordinary(may)))
        val report = lake.load(june, may)
        assert(report.results.map(_.status) == Vector("BLOCKED", "OK"))
        assert(lake.warehouse.calls == Vector("calendar", "replace 2026-05"))
    }

    test("an interruption during the load asks for a replay and starts no other month") {
        val lake = new LocalLake(may -> Seq(ordinary(may)), june -> Seq(ordinary(june)))
        assert(lake.publishAndLoad(may, june).success)
        val untouched = lake.outputs(june)
        lake.warehouse.onReplace = month =>
            if (month == may) throw new InterruptedException("Warehouse load interrupted")
        val report = lake.publishAndLoad(may, june)
        assert(Thread.interrupted(), "The interruption stays pending until the run is reported")
        assert(report.interrupted && report.results.map(_.toString) ==
            Vector(s"2026-05: INTERRUPTED $replay", "2026-06: NOT STARTED"))
        assert(lake.summary(may).isEmpty && lake.receipt(may).isEmpty && lake.outputs(june) == untouched)
        lake.warehouse.onReplace = _ => ()
        assert(lake.publishAndLoad(may).success && lake.warehouse.loaded(may).size == 1)
    }

    test("an interruption while the calendar is read starts no month and changes nothing") {
        val lake = new LocalLake(may -> Seq(ordinary(may)))
        assert(lake.publish(may).success)
        val before = lake.snapshot
        lake.warehouse.unreachable = Some(new InterruptedException("Warehouse calendar interrupted"))
        val report = lake.publishAndLoad(may)
        assert(Thread.interrupted(), "The interruption stays pending until the run is reported")
        assert(report.interrupted && report.results.map(_.toString) == Vector("2026-05: NOT STARTED"))
        assert(lake.snapshot == before && lake.warehouse.calls == Vector("calendar"))
    }
}
