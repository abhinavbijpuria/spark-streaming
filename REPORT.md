# Lab — Introduction to Spark Streaming: Report

## How to run

All commands are run from the `spark-streaming` folder.

```bash
# once: Python environment for the producer and the debug consumer
python3 -m venv .bigdata
source .bigdata/bin/activate
pip install -r requirements.txt

# once: the topic
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
  --create --topic transactions_stream --partitions 3 --replication-factor 1

# terminal 1: the Spark job (Ctrl+C to stop)
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.0 spark_kafka_stream.py

# terminal 2: send the data
python kafka/producer.py

# optional: check what is in the topic, without Spark
python kafka/consumer.py
```

Notes on my setup:

- Kafka is the `apache/kafka:3.9.0` container from the previous Kafka lab, on
  `localhost:9092`. I did not start the `docker-compose.yml` of this folder,
  because its container is also named `kafka` and uses the same port 9092.
- Spark is installed on my laptop (Spark 4.2.0, Scala 2.13, Java 21), not in
  Docker. It runs in `local[*]` mode.
- Spark cannot talk to Kafka by default. The `--packages` option downloads the
  Kafka connector. Its version must match Spark (4.2.0) and Scala (2.13).

## What each file does

| File | Role |
|---|---|
| `utils/schema.py` | Turns a CSV row into a typed event, and gives Spark the matching schema |
| `kafka/producer.py` | Reads `data/transactions.csv`, sends each row as JSON to `transactions_stream`, key = `user_id` |
| `kafka/consumer.py` | Simple Kafka consumer to check the topic when debugging |
| `spark_kafka_stream.py` | The Spark job: read from Kafka, parse, filter, write |

## What I saw

### Task 1 — Kafka and Spark are two systems

Kafka runs in a Docker container. Spark runs as a Java process on my laptop.
I can stop Spark and Kafka keeps the messages. I can run the producer with no
Spark running, and Spark reads the messages later.

### Tasks 2 and 3 — Reading from Kafka

`spark.readStream` gives a streaming DataFrame (`isStreaming` prints `True`).
Its schema is always the same, whatever I send:

```
key: binary, value: binary, topic: string, partition: integer,
offset: long, timestamp: timestamp, timestampType: integer
```

So Spark sees a Kafka message as a row. My data is inside `value`, as bytes.

Difference from batch: I use `readStream` / `writeStream` instead of
`read` / `write`, nothing runs until `.start()`, and the program never ends by
itself. It has to wait with `awaitAnyTermination()`.

### Task 4 — Bytes to text

`col("value").cast("string")` turns the bytes into JSON text, for example
`{"transaction_id": 1, "user_id": 103, "amount": 171.07, "timestamp": "2024-01-01 10:00:20"}`.
Then `from_json` with the schema turns that text into real columns
(`transaction_id`, `user_id`, `amount`, `timestamp`).

### Task 5 — Filter

`filter(col("amount") > 200)` keeps the large transactions. It is exactly the
code I would write on a normal batch DataFrame.

Result: the producer sent 200 events and 133 of them have an amount above 200.
The file sink contained exactly 133 rows, the same number I get by counting in
the CSV file.

### Task 6 — Sinks and micro-batches

I used two kinds of sink:

- **console**: one query prints every message as text, another prints only the
  filtered rows
- **files**: the filtered rows are saved as JSON in `output/high_value/`

With a trigger of 5 seconds, Spark does not handle messages one by one. Every
5 seconds it takes everything that arrived since the last time and processes it
as one small batch (`Batch: 0`, `Batch: 1`, ...). I ran the producer with a
0.1 second pause (`python kafka/producer.py 0.1`), so about 10 events per
second, and each batch had several tens of rows. When no new message arrives,
no new batch is printed.

The file sink needs a checkpoint folder. Spark saves there the Kafka offsets
already written. If I restart the job, it continues from that place and does
not write the same rows again. The console queries have no fixed checkpoint, so
after a restart they read the topic again from the start
(`startingOffsets = earliest`).

## Reflection questions

**How is Spark Streaming different from a Kafka consumer?**

- A Kafka consumer gives me messages one by one, and I write all the logic
  myself in Python (parsing, filtering, saving, errors).
- Spark gives me a table (DataFrame) that keeps growing. I describe what I want
  (`select`, `filter`) and Spark does the work in micro-batches.
- Spark can use many cores or many machines. My consumer is one process.
- Spark remembers its position in its own checkpoint, not in a Kafka consumer
  group.

**What role does Kafka play in this pipeline?**

Kafka stores and transports the events. It receives them from the producer,
keeps them in order inside each partition, and lets any reader read them, now
or later. It does no computation on the data.

**What role does Spark play?**

Spark does the computation. It reads the events from Kafka, turns bytes into
columns, filters them, and writes the result somewhere else. It does not store
the source data.

**Why separate data storage (Kafka) from computation (Spark)?**

- If Spark stops or crashes, no data is lost. Kafka keeps it and Spark
  continues from its checkpoint.
- If my Spark code has a bug, I fix it and read the same data again.
- Several programs can read the same topic for different purposes.
- The producer does not need to wait for Spark. Kafka absorbs the peaks.
- Each part can be scaled alone: more partitions/brokers for Kafka, more
  cores/executors for Spark.
