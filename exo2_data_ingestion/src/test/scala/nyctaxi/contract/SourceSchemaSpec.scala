package nyctaxi.contract

import org.scalatest.funsuite.AnyFunSuite

/** The variants must stay the schemas decoded from the pinned files. */
class SourceSchemaSpec extends AnyFunSuite {
    private val common =
        "VendorID INT,tpep_pickup_datetime TIMESTAMP_NTZ,tpep_dropoff_datetime TIMESTAMP_NTZ," +
            "passenger_count BIGINT,trip_distance DOUBLE,RatecodeID BIGINT,store_and_fwd_flag STRING," +
            "PULocationID INT,DOLocationID INT,payment_type BIGINT,fare_amount DOUBLE,extra DOUBLE," +
            "mta_tax DOUBLE,tip_amount DOUBLE,tolls_amount DOUBLE,improvement_surcharge DOUBLE," +
            "total_amount DOUBLE,congestion_surcharge DOUBLE,Airport_fee DOUBLE,cbd_congestion_fee DOUBLE"

    test("variant A has the 20 common columns and variant B adds request_source") {
        assert(SourceSchema.A.schema.toDDL == common && !SourceSchema.A.hasRequestSource)
        assert(SourceSchema.B.schema.toDDL == s"$common,request_source STRING")
        assert(SourceSchema.B.hasRequestSource)
    }

    test("each selected month belongs to exactly one variant") {
        assert(SourceSchema.variants.flatMap(_.months).sortBy(_.value) == Month.selected)
        assert(SourceSchema.A.months == Set(Month("2026-05")))
    }
}
