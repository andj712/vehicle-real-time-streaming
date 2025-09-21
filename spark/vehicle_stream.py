#!/usr/bin/env python3
# vehicle_stream.py
import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, split
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType

def main(bootstrap_servers, topic, output_path):
    spark = SparkSession.builder \
        .appName("VehicleTelemetryStream") \
        .getOrCreate()

    # definiraj schema za JSON koji šalje producer
    schema = StructType([
        StructField("tacho_date", StringType()),
        StructField("tacho_time", StringType()),
        StructField("asset", StringType()),
        StructField("driver", StringType()),
        StructField("type", StringType()),
        StructField("gps_accuracy", IntegerType()),
        StructField("gps_direction", StringType()),
        StructField("gps_direction_value", IntegerType()),
        StructField("gps_position", StringType()),
        StructField("ignition", IntegerType()),
        StructField("odometer", DoubleType()),
        StructField("rpm1", IntegerType()),
        StructField("speed", IntegerType()),
        StructField("driver_seatbelt", IntegerType()),
        StructField("panic_button", IntegerType()),
        StructField("power_meter", DoubleType()),
        StructField("g", DoubleType())
    ])

    raw = spark.readStream.format("kafka") \
        .option("kafka.bootstrap.servers", bootstrap_servers) \
        .option("subscribe", topic) \
        .option("startingOffsets", "earliest") \
        .load()

    json_df = raw.selectExpr("CAST(value AS STRING) as json_str")
    parsed = json_df.select(from_json(col("json_str"), schema).alias("data")).select("data.*")

    # primer transformacija: parsiraj gps_position u latitude/longitude
    split_gps = split(parsed.gps_position, " ")
    parsed2 = parsed.withColumn("latitude", split_gps.getItem(0).cast("double")) \
                    .withColumn("longitude", split_gps.getItem(1).cast("double"))

    # ispiši u konzolu (debug)
    console_query = parsed2.writeStream \
        .outputMode("append") \
        .format("console") \
        .option("truncate", False) \
        .start()

    # i upiši u Parquet u output_path (append)
    parquet_query = parsed2.writeStream \
        .outputMode("append") \
        .format("parquet") \
        .option("path", output_path) \
        .option("checkpointLocation", output_path + "/_checkpoints") \
        .start()

    console_query.awaitTermination()
    parquet_query.awaitTermination()

if __name__ == "__main__":
    if len(sys.argv) < 4:
        print("Usage: vehicle_stream.py <bootstrap_servers> <topic> <parquet_output_path>")
        sys.exit(1)
    main(sys.argv[1], sys.argv[2], sys.argv[3])
