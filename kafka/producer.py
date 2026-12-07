# Write your kafka producer code here
#
# Reads data/transactions.csv and sends each row to Kafka as a JSON event.
#
# Usage (from the spark-streaming folder):
#   python kafka/producer.py                -> 200 events, one every 0.2 s
#   python kafka/producer.py 0.05           -> same, but faster
import csv
import json
import os
import sys
import time

# Let this script find utils/schema.py, which lives one folder up.
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.append(ROOT)

from kafka import KafkaProducer  # noqa: E402

from utils.schema import csv_row_to_event  # noqa: E402

BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC = "transactions_stream"
CSV_PATH = os.path.join(ROOT, "data", "transactions.csv")
DELAY_SECONDS = float(sys.argv[1]) if len(sys.argv) > 1 else 0.2


def main():
    producer = KafkaProducer(bootstrap_servers=BOOTSTRAP_SERVERS)
    sent = 0
    rejected = 0
    try:
        with open(CSV_PATH, newline="") as f:
            for row in csv.DictReader(f):
                try:
                    event = csv_row_to_event(row)
                except (ValueError, TypeError, KeyError) as e:
                    rejected += 1
                    print(f"Rejected row {row}: {e}")
                    continue

                # user_id is the key, so one user's events stay in one partition.
                key = str(event["user_id"]).encode("utf-8")
                value = json.dumps(event).encode("utf-8")
                meta = producer.send(TOPIC, key=key, value=value).get(timeout=10)
                print(f"partition={meta.partition} offset={meta.offset} event={event}")
                sent += 1
                time.sleep(DELAY_SECONDS)  # stream gradually, not all at once
    except KeyboardInterrupt:
        pass
    finally:
        producer.flush()
        producer.close()
        print(f"Done. Sent {sent} events to '{TOPIC}'. Rejected {rejected}.")


if __name__ == "__main__":
    main()
