import json
import boto3
from boto3.dynamodb.types import TypeDeserializer
from decimal import Decimal

kinesis = boto3.client("kinesis")
deserializer = TypeDeserializer()

STREAM_NAME = "dynamodb_stream_logger"


def convert_value(val):
    if isinstance(val, Decimal):
        return int(val) if val % 1 == 0 else float(val)

    if isinstance(val, dict):
        return {k: convert_value(v) for k, v in val.items()}

    if isinstance(val, list):
        return [convert_value(v) for v in val]

    return val


def convert_ddb_item(item):
    return {
        k: convert_value(deserializer.deserialize(v))
        for k, v in item.items()
    }


def extract_table_name(record):
    return record["eventSourceARN"].split("/")[1]


def extract_id(keys):
    if len(keys) == 1:
        return list(keys.values())[0]
    return keys


def build_payload(record):
    event_name = record.get("eventName")

    if "dynamodb" not in record:
        print("Record senza dynamodb:", record)
        return None

    table = extract_table_name(record)

    keys = convert_ddb_item(record["dynamodb"]["Keys"])
    _id = extract_id(keys)

    seq = record["dynamodb"].get("SequenceNumber")
    ts = record["dynamodb"].get("ApproximateCreationDateTime")

    base = {
        "table": table,
        "_id": _id,
        "seq": seq,
        "ts": ts
    }

    if event_name in ("INSERT", "MODIFY"):
        new_image = record["dynamodb"].get("NewImage")
        doc = convert_ddb_item(new_image) if new_image else None

        return {
            **base,
            "op": event_name,
            "doc": doc
        }

    elif event_name == "REMOVE":
        return {
            **base,
            "op": "REMOVE"
        }

    print("Event ignored:", event_name)
    return None


def lambda_handler(event, context):
    print("EVENT:", json.dumps(event))

    if "Records" not in event:
        print("No Records in the payload")
        return {"status": "ignored"}

    records = []

    for record in event["Records"]:
        payload = build_payload(record)

        if not payload:
            continue

        partition_key = f"{payload['table']}#{payload['_id']}"

        records.append({
            "Data": json.dumps(payload),
            "PartitionKey": partition_key
        })

    print("Records ready for Kinesis:", len(records))

    if not records:
        print("No records to send")
        return {"status": "no_data"}

    response = kinesis.put_records(
        StreamName=STREAM_NAME,
        Records=records
    )

    print("Kinesis response:", response)

    # check Kinesis errors
    if response["FailedRecordCount"] > 0:
        print("ERRORI KINESIS:", response["Records"])

    return {
        "status": "ok",
        "sent": len(records),
        "failed": response["FailedRecordCount"]
    }