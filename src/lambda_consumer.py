"""
Kinesis Stream Consumer (Lambda)
================================
Reads batches of records from a Kinesis Data Stream,
parses IoT telemetry payloads, and writes them to DynamoDB.

Triggered by Kinesis event source mapping.
"""

import base64
import json
import logging
import os
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any, Optional

import boto3
from botocore.exceptions import ClientError

logger = logging.getLogger()
logger.setLevel(logging.INFO)

DYNAMODB_TABLE_NAME = os.environ.get("DYNAMODB_TABLE_NAME", "iot-sensor-readings")
ALERT_FUNCTION_NAME = os.environ.get("ALERT_FUNCTION_NAME", "iot-alert-handler")
TEMP_THRESHOLD = float(os.environ.get("TEMP_THRESHOLD", "45.0"))
HUMIDITY_HIGH = float(os.environ.get("HUMIDITY_HIGH_THRESHOLD", "85.0"))
HUMIDITY_LOW = float(os.environ.get("HUMIDITY_LOW_THRESHOLD", "20.0"))

dynamodb = boto3.resource("dynamodb")
table = dynamodb.Table(DYNAMODB_TABLE_NAME)
lambda_client = boto3.client("lambda")


def handler(event: dict, context: Any) -> dict:
    """Lambda entry point for Kinesis stream events."""
    logger.info("Received %d records from Kinesis", len(event.get("Records", [])))

    batch_item_failures = []

    for record in event.get("Records", []):
        try:
            payload = decode_record(record)
            if payload is None:
                continue

            validate_payload(payload)
            write_to_dynamodb(payload)
            check_and_invoke_alerts(payload)

        except Exception as e:
            seq = record.get("kinesis", {}).get("sequenceNumber", "unknown")
            logger.error("Failed to process record %s: %s", seq, e)
            batch_item_failures.append({"itemIdentifier": seq})

    return {"batchItemFailures": batch_item_failures}


def decode_record(record: dict) -> Optional[dict]:
    """Decode and parse a single Kinesis record."""
    try:
        raw_data = base64.b64decode(record["kinesis"]["data"])
        return json.loads(raw_data)
    except (KeyError, json.JSONDecodeError) as e:
        logger.warning("Skipping malformed record: %s", e)
        return None


def validate_payload(payload: dict) -> None:
    """Validate required fields are present."""
    required = ["device_id", "timestamp", "temperature", "humidity", "pressure"]
    for field in required:
        if field not in payload:
            raise ValueError(f"Missing required field: {field}")


def write_to_dynamodb(payload: dict) -> None:
    """Write a validated telemetry record to DynamoDB.

    Uses Decimal for numeric fields — DynamoDB does not accept float.
    PK=device_id, SK=timestamp gives efficient per-device time-series queries.
    """
    item = {
        "device_id": payload["device_id"],
        "timestamp": payload["timestamp"],
        "temperature": Decimal(str(payload["temperature"])),
        "humidity": Decimal(str(payload["humidity"])),
        "pressure": Decimal(str(payload["pressure"])),
        "firmware_version": payload.get("firmware_version", "unknown"),
        "ingestion_timestamp": datetime.now(timezone.utc).isoformat(),
    }

    try:
        table.put_item(Item=item)
        logger.info("Wrote record for device %s at %s", payload["device_id"], payload["timestamp"])
    except ClientError as e:
        logger.error("DynamoDB write failed: %s", e)
        raise


def check_and_invoke_alerts(payload: dict) -> None:
    """Invoke the alert handler Lambda if any reading exceeds thresholds."""
    temp = payload.get("temperature", 0)
    humidity = payload.get("humidity", 50)

    is_anomaly = (
        temp > TEMP_THRESHOLD
        or humidity > HUMIDITY_HIGH
        or humidity < HUMIDITY_LOW
    )

    if not is_anomaly:
        return

    logger.warning("Anomaly detected for device %s — invoking alert handler", payload["device_id"])
    try:
        lambda_client.invoke(
            FunctionName=ALERT_FUNCTION_NAME,
            InvocationType="Event",          # async — don't block the consumer
            Payload=json.dumps(payload).encode("utf-8"),
        )
    except ClientError as e:
        logger.error("Failed to invoke alert handler: %s", e)
