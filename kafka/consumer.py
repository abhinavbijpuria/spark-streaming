# Write your kafka consumer debugger code here
#
# A plain Kafka consumer, used only to check what is really in the topic.
# If Spark shows nothing, run this first: it tells you whether the problem
# is in Kafka (no messages) or in the Spark job.
#
# Usage (from the spark-streaming folder):
#   python kafka/consumer.py                      -> topic transactions_stream
#   python kafka/consumer.py <topic>
from kafka import KafkaConsumer

import sys

BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC = sys.argv[1] if len(sys.argv) > 1 else "transactions_stream"


def main():
    # group_id=None: no group, no saved position. It always reads from the
    # start and never disturbs anything else that reads the topic.
    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        group_id=None,
        auto_offset_reset="earliest",
    )
    print(f"Reading '{TOPIC}' from the beginning. Press Ctrl+C to stop.")
    count = 0
    try:
        for message in consumer:
            key = message.key.decode("utf-8") if message.key else None
            value = message.value.decode("utf-8", errors="replace")
            print(
                f"partition={message.partition} offset={message.offset} "
                f"key={key} value={value}"
            )
            count += 1
    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()
        print(f"\nStopped. Read {count} messages.")


if __name__ == "__main__":
    main()
