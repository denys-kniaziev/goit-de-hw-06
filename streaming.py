import argparse
from pathlib import Path

from pyspark.sql import SparkSession, functions as F, types as T


ROOT = Path(__file__).resolve().parent
READING_SCHEMA = T.StructType([
    T.StructField("id", T.StringType()),
    T.StructField("temperature", T.DoubleType()),
    T.StructField("humidity", T.DoubleType()),
    T.StructField("timestamp", T.StringType()),
])
CONDITION_SCHEMA = (
    "id int, humidity_min double, humidity_max double, "
    "temperature_min double, temperature_max double, code string, message string"
)


def read_conditions(spark, path):
    return (
        spark.read.option("header", True).option("mode", "FAILFAST")
        .option("enforceSchema", False).schema(CONDITION_SCHEMA).csv(str(path))
    )


def aggregate_readings(readings):
    return (
        readings.withWatermark("timestamp", "10 seconds")
        .groupBy(F.window("timestamp", "1 minute", "30 seconds"))
        .agg(F.avg("temperature").alias("t_avg"), F.avg("humidity").alias("h_avg"))
    )


def match_alerts(averages, conditions):
    temperature_disabled = (
        (F.col("temperature_min") == -999) & (F.col("temperature_max") == -999)
    )
    humidity_disabled = (
        (F.col("humidity_min") == -999) & (F.col("humidity_max") == -999)
    )
    temperature_matches = (
        (F.col("t_avg") > F.col("temperature_min"))
        & (F.col("t_avg") < F.col("temperature_max"))
    )
    humidity_matches = (
        (F.col("h_avg") > F.col("humidity_min"))
        & (F.col("h_avg") < F.col("humidity_max"))
    )
    return (
        averages.crossJoin(F.broadcast(conditions))
        .filter(
            (temperature_disabled | temperature_matches)
            & (humidity_disabled | humidity_matches)
        )
        .select("window", "t_avg", "h_avg", "code", "message")
        .withColumn("timestamp", F.current_timestamp())
    )


def write_batch(averages, batch_id, bootstrap, output_topic, conditions_path):
    averages.persist()
    try:
        if averages.isEmpty():
            return
        print(f"\nBATCH {batch_id}: finalized window averages", flush=True)
        averages.orderBy("window").show(20, truncate=False)
        # Reload rules for each finalized batch; no code change is needed.
        conditions = read_conditions(averages.sparkSession, conditions_path)
        alerts = match_alerts(averages, conditions).persist()
        try:
            if alerts.isEmpty():
                print("No alert conditions matched.", flush=True)
                return
            alerts.orderBy("window", "code").show(20, truncate=False)
            messages = alerts.select(
                F.concat_ws(
                    "|", F.col("window.start").cast("string"),
                    F.col("window.end").cast("string"), F.col("code"),
                ).alias("key"),
                F.to_json(F.struct(*alerts.columns)).alias("value"),
            )
            (
                messages.write.format("kafka")
                .option("kafka.bootstrap.servers", bootstrap)
                .option("topic", output_topic).option("kafka.acks", "all").save()
            )
            print(f"SENT {alerts.count()} alerts -> {output_topic}", flush=True)
        finally:
            alerts.unpersist()
    finally:
        averages.unpersist()


def main():
    parser = argparse.ArgumentParser(description="Window sensor data and publish Kafka alerts.")
    parser.add_argument("--bootstrap", default="127.0.0.1:9092")
    parser.add_argument("--input-topic", default="building_sensors_denys_kniaziev_hw06")
    parser.add_argument("--output-topic", default="alerts_denys_kniaziev_hw06")
    parser.add_argument("--conditions", default=str(ROOT / "alerts_conditions.csv"))
    parser.add_argument("--checkpoint", default=str(ROOT / ".checkpoints" / "alerts"))
    parser.add_argument("--run-seconds", type=int, default=0, help="0 means continuous.")
    args = parser.parse_args()
    if args.run_seconds < 0:
        parser.error("run-seconds must not be negative")

    spark = (
        SparkSession.builder.master("local[2]").appName("SensorWindowAlerts")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.session.timeZone", "UTC").getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    query = None
    try:
        raw = (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", args.bootstrap)
            .option("subscribe", args.input_topic)
            .option("startingOffsets", "earliest").load()
        )
        readings = (
            raw.select(F.from_json(F.col("value").cast("string"), READING_SCHEMA).alias("data"))
            .select("data.*").withColumn("timestamp", F.to_timestamp("timestamp"))
            .dropna(subset=["id", "timestamp", "temperature", "humidity"])
        )
        averages = aggregate_readings(readings)
        query = (
            averages.writeStream.outputMode("append")
            .option("checkpointLocation", str(Path(args.checkpoint).resolve()))
            .trigger(processingTime="5 seconds")
            .foreachBatch(lambda batch, batch_id: write_batch(
                batch, batch_id, args.bootstrap, args.output_topic, args.conditions
            )).start()
        )
        print(f"STREAMING {args.input_topic} -> {args.output_topic}", flush=True)
        print("Window=1 minute; slide=30 seconds; watermark=10 seconds; timezone=UTC", flush=True)
        if args.run_seconds:
            query.awaitTermination(args.run_seconds)
        else:
            query.awaitTermination()
    except KeyboardInterrupt:
        print("\nStreaming stopped.", flush=True)
    finally:
        if query is not None:
            query.stop()
        spark.stop()


if __name__ == "__main__":
    main()
