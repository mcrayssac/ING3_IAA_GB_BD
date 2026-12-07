package nyctaxi.contract

import org.scalatest.funsuite.AnyFunSuite

/** The published schema is read by three later consumers, so its 24 columns are spelled out here. */
class PublishedRowSpec extends AnyFunSuite {
    test("names, order, types, and nullability follow the published row of the contract") {
        assert(PublishedRow.schema.toDDL ==
            "VendorID INT,tpep_pickup_datetime TIMESTAMP_NTZ,tpep_dropoff_datetime TIMESTAMP_NTZ," +
            "passenger_count BIGINT,trip_distance DOUBLE,RatecodeID BIGINT,store_and_fwd_flag STRING," +
            "PULocationID INT,DOLocationID INT,payment_type BIGINT,fare_amount DECIMAL(12,2)," +
            "extra DECIMAL(12,2),mta_tax DECIMAL(12,2),tip_amount DECIMAL(12,2),tolls_amount DECIMAL(12,2)," +
            "improvement_surcharge DECIMAL(12,2),total_amount DECIMAL(12,2)," +
            "congestion_surcharge DECIMAL(12,2),airport_fee DECIMAL(12,2),cbd_congestion_fee DECIMAL(12,2)," +
            "request_source STRING,trip_duration_seconds DOUBLE,quality_flags ARRAY<STRING> NOT NULL," +
            "source_month STRING NOT NULL")
        assert(PublishedRow.schema.size == 24)
    }

    test("Airport_fee is the only renamed field") {
        val renamed = PublishedRow.schema.fieldNames.filter(field => PublishedRow.sourceName(field) != field)
        assert(renamed.toSeq == Seq("airport_fee") && PublishedRow.sourceName("airport_fee") == "Airport_fee")
    }
}
