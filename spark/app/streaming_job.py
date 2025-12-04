import os
from typing import Optional

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, DoubleType, ArrayType, LongType,
)


def get_env(name: str, default: Optional[str] = None) -> str:
    value = os.environ.get(name, default)
    if value is None:
        raise RuntimeError(f"Missing required env var: {name}")
    return value


def build_payload_schema() -> StructType:
    vehicle_schema = StructType(
        [
            StructField("entity_id", StringType()),
            StructField("timestamp", LongType()),
            StructField(
                "vehicle",
                StructType(
                    [
                        StructField("id", StringType()),
                        StructField("label", StringType()),
                        StructField("license_plate", StringType()),
                    ]
                ),
            ),
            StructField(
                "trip",
                StructType(
                    [
                        StructField("trip_id", StringType()),
                        StructField("route_id", StringType()),
                        StructField("direction_id", IntegerType()),
                        StructField("start_time", StringType()),
                        StructField("start_date", StringType()),
                    ]
                ),
            ),
            StructField(
                "position",
                StructType(
                    [
                        StructField("latitude", DoubleType()),
                        StructField("longitude", DoubleType()),
                        StructField("bearing", DoubleType()),
                        StructField("speed", DoubleType()),
                    ]
                ),
            ),
            StructField("current_stop_sequence", IntegerType()),
            StructField("stop_id", StringType()),
            StructField("current_status", IntegerType()),
            StructField("congestion_level", IntegerType()),
        ]
    )

    payload_schema = StructType(
        [
            StructField("fetched_at", StringType()),
            StructField("source_url", StringType()),
            StructField("status_code", IntegerType()),
            StructField("data_format", StringType()),
            StructField("vehicles", ArrayType(vehicle_schema)),
        ]
    )
    return payload_schema


def foreach_batch_writer(pg_url: str, pg_user: str, pg_password: str):
    def _write(batch_df: DataFrame, batch_id: int):
        # Append rows to vehicle_positions
        (
            batch_df.select(
                "observed_at",
                "vehicle_id",
                "route_id",
                "trip_id",
                "latitude",
                "longitude",
                "bearing",
                "speed_mps",
                "delay_seconds",
                "raw_payload",
            )
            .write.format("jdbc")
            .option("url", pg_url)
            .option("dbtable", "vehicle_positions")
            .option("user", pg_user)
            .option("password", pg_password)
            .option("driver", "org.postgresql.Driver")
            .mode("append")
            .save()
        )

    return _write


def main() -> None:
    kafka_bootstrap = get_env("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
    topic = os.environ.get("KAFKA_TOPIC", "transport.raw")
    pg_url = get_env("POSTGRES_JDBC_URL", "jdbc:postgresql://postgres:5432/transport_db")
    pg_user = get_env("POSTGRES_USER", "postgres")
    pg_password = get_env("POSTGRES_PASSWORD", "postgres")
    checkpoint = os.environ.get("CHECKPOINT_DIR", "/opt/app/checkpoints/transport_raw")

    spark = (
        SparkSession.builder.appName("transport-streaming")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )

    payload_schema = build_payload_schema()

    raw_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", kafka_bootstrap)
        .option("subscribe", topic)
        # Use earliest during dev so we see existing messages; switch to latest in prod
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .load()
    )

    # Parse JSON value
    parsed = raw_stream.select(
        F.col("key"),
        F.col("timestamp").alias("kafka_ts"),
        F.from_json(F.col("value").cast("string"), payload_schema).alias("p"),
    )

    # Explode vehicles
    exploded = parsed.select(
        F.col("p.fetched_at").alias("fetched_at"),
        F.explode_outer(F.col("p.vehicles")).alias("veh"),
        F.col("p").alias("raw")
    )

    # Build final dataframe
    with_cols = (
        exploded
        .withColumn(
            "observed_at",
            F.coalesce(
                F.to_timestamp(F.from_unixtime(F.col("veh.timestamp"))),
                F.to_timestamp(F.col("fetched_at"))
            )
        )
        .withColumn("vehicle_id", F.col("veh.vehicle.id"))
        .withColumn("route_id", F.col("veh.trip.route_id"))
        .withColumn("trip_id", F.col("veh.trip.trip_id"))
        .withColumn("latitude", F.col("veh.position.latitude"))
        .withColumn("longitude", F.col("veh.position.longitude"))
        .withColumn("bearing", F.col("veh.position.bearing"))
        .withColumn("speed_mps", F.col("veh.position.speed"))
        .withColumn("delay_seconds", F.lit(None).cast(IntegerType()))
        .withColumn("raw_payload", F.to_json(F.col("raw")))
        .drop("veh", "raw")
    )

    # Filter out rows missing required coordinates
    with_cols = with_cols.where(F.col("latitude").isNotNull() & F.col("longitude").isNotNull())

    def log_and_write(batch_df: DataFrame, batch_id: int):
        cnt = batch_df.count()
        print(f"[streaming] batch_id={batch_id} rows={cnt}")
        if cnt > 0:
            foreach_batch_writer(pg_url, pg_user, pg_password)(batch_df, batch_id)

    query = (
        with_cols.writeStream.outputMode("append")
        .option("checkpointLocation", checkpoint)
        .foreachBatch(log_and_write)
        .start()
    )

    query.awaitTermination()


if __name__ == "__main__":
    main()


