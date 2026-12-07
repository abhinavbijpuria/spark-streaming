# Write your csv to json transformation code here
#
# One place that describes what a transaction event looks like.
#   - the producer uses csv_row_to_event() to turn a CSV row into a JSON event
#   - the Spark job uses spark_schema() to read that JSON back into columns
from datetime import datetime

TIMESTAMP_FORMAT = "%Y-%m-%d %H:%M:%S"


def csv_row_to_event(row):
    """Turn one CSV row (a dict of strings) into a typed event.

    Raises ValueError / KeyError / TypeError if the row is not usable.
    """
    event = {
        "transaction_id": int(row["transaction_id"]),
        "user_id": int(row["user_id"]),
        "amount": float(row["amount"]),
        "timestamp": row["timestamp"],
    }
    # Check the timestamp really is a date in the format we promise.
    datetime.strptime(event["timestamp"], TIMESTAMP_FORMAT)
    return event


def spark_schema():
    """The same event, described for Spark's from_json()."""
    # Imported here so the producer can use this file without pyspark installed.
    from pyspark.sql.types import (
        DoubleType,
        IntegerType,
        StringType,
        StructField,
        StructType,
    )

    return StructType(
        [
            StructField("transaction_id", IntegerType()),
            StructField("user_id", IntegerType()),
            StructField("amount", DoubleType()),
            StructField("timestamp", StringType()),
        ]
    )
