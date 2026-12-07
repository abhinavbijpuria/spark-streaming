## Spark Streaming — Kafka to Spark Pipeline (Introduction Lab)
#
# Run from the spark-streaming folder:
#   spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.0 \
#       spark_kafka_stream.py
#
# Stop it with Ctrl+C.
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json

from utils.schema import spark_schema

HIGH_VALUE_THRESHOLD = 200.0  # keep transactions above this amount


def main():
    """
    Main entry point of the Spark Streaming application.
    """

    # TODO 2: Create a SparkSession
    # local[*] = run Spark on this machine, using all CPU cores.
    spark = (
        SparkSession.builder.appName("KafkaToSparkIntro")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")  # hide the INFO noise

    # TODO 3: Define Kafka connection parameters
    kafka_bootstrap_servers = "localhost:9092"
    kafka_topic = "transactions_stream"

    # TODO 4: Read data from Kafka as a streaming DataFrame
    # readStream (not read) is what makes this a stream instead of a batch.
    kafka_df = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", kafka_bootstrap_servers)
        .option("subscribe", kafka_topic)
        .option("startingOffsets", "earliest")  # first run: start at offset 0
        .load()
    )

    # TODO 5: Inspect the schema of the streaming DataFrame
    print("Is this a streaming DataFrame?", kafka_df.isStreaming)
    print("Schema as it comes from Kafka (key and value are binary):")
    kafka_df.printSchema()

    # TODO 6: Convert the Kafka message value from bytes to string
    messages_df = kafka_df.select(
        col("key").cast("string").alias("key"),
        col("value").cast("string").alias("value"),
        "partition",
        "offset",
    )

    # TODO 7: Apply a simple transformation
    # Turn the JSON text into real columns, then keep only large amounts.
    events_df = messages_df.select(
        from_json(col("value"), spark_schema()).alias("event"),
        "partition",
        "offset",
    ).select("event.*", "partition", "offset")

    high_value_df = events_df.filter(col("amount") > HIGH_VALUE_THRESHOLD)

    print("Schema after parsing the JSON:")
    high_value_df.printSchema()

    # TODO 8: Write the streaming output
    # Sink 1 - console: every message as plain text, to see what arrives.
    raw_query = (
        messages_df.writeStream.queryName("raw_messages")
        .format("console")
        .outputMode("append")
        .option("truncate", "false")
        .option("numRows", 10)
        .trigger(processingTime="5 seconds")  # one micro-batch every 5 s
        .start()
    )

    # Sink 2 - console: only the filtered, high-value transactions.
    console_query = (
        high_value_df.writeStream.queryName("high_value_console")
        .format("console")
        .outputMode("append")
        .option("truncate", "false")
        .option("numRows", 10)
        .trigger(processingTime="5 seconds")
        .start()
    )

    # Sink 3 - files: the same filtered rows, saved as JSON files.
    # The checkpoint folder is where Spark remembers which offsets it has
    # already written, so a restart does not write the same rows twice.
    file_query = (
        high_value_df.writeStream.queryName("high_value_files")
        .format("json")
        .outputMode("append")
        .option("path", "output/high_value")
        .option("checkpointLocation", "output/checkpoints/high_value")
        .trigger(processingTime="5 seconds")
        .start()
    )

    # TODO 9: Keep the streaming query running
    # Without this the script would end at once and the stream would stop.
    try:
        spark.streams.awaitAnyTermination()
    except KeyboardInterrupt:
        print("\nStopping...")
    finally:
        # TODO 10: Gracefully stop the Spark session
        for query in spark.streams.active:
            query.stop()
        spark.stop()
        print("Spark stopped.")


if __name__ == "__main__":
    main()
