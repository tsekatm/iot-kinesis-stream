"""
Alert Handler (Lambda)
======================
Receives anomalous IoT telemetry readings, detects which thresholds
were breached, publishes alerts to SNS, and emits custom CloudWatch metrics.
"""

import json
import logging
import os
from datetime import datetime, timezone
from typing import Any

import boto3
from botocore.exceptions import ClientError

logger = logging.getLogger()
logger.setLevel(logging.INFO)

SNS_TOPIC_ARN = os.environ.get("SNS_TOPIC_ARN", "")
TEMP_THRESHOLD = float(os.environ.get("TEMP_THRESHOLD", "45.0"))
HUMIDITY_HIGH_THRESHOLD = float(os.environ.get("HUMIDITY_HIGH_THRESHOLD", "85.0"))
HUMIDITY_LOW_THRESHOLD = float(os.environ.get("HUMIDITY_LOW_THRESHOLD", "20.0"))

sns_client = boto3.client("sns")
cloudwatch_client = boto3.client("cloudwatch")


def handler(event: dict, context: Any) -> dict:
    """Lambda entry point for alert processing."""
    logger.info("Alert handler invoked for device %s", event.get("device_id"))

    anomalies = detect_anomalies(event)

    if anomalies:
        publish_sns_alert(event, anomalies)
        publish_cloudwatch_metric(event, anomalies)

    return {"statusCode": 200, "anomalies_detected": len(anomalies)}


def detect_anomalies(payload: dict) -> list:
    """Evaluate telemetry against configured thresholds.

    Returns a list of anomaly descriptors, each with:
        field, value, threshold, direction ("above" | "below")
    """
    anomalies = []

    temp = payload.get("temperature")
    if temp is not None and temp > TEMP_THRESHOLD:
        anomalies.append({
            "field": "temperature",
            "value": float(temp),
            "threshold": TEMP_THRESHOLD,
            "direction": "above",
        })

    humidity = payload.get("humidity")
    if humidity is not None:
        if humidity > HUMIDITY_HIGH_THRESHOLD:
            anomalies.append({
                "field": "humidity",
                "value": float(humidity),
                "threshold": HUMIDITY_HIGH_THRESHOLD,
                "direction": "above",
            })
        elif humidity < HUMIDITY_LOW_THRESHOLD:
            anomalies.append({
                "field": "humidity",
                "value": float(humidity),
                "threshold": HUMIDITY_LOW_THRESHOLD,
                "direction": "below",
            })

    return anomalies


def publish_sns_alert(payload: dict, anomalies: list) -> None:
    """Publish a human-readable alert to SNS."""
    if not SNS_TOPIC_ARN:
        logger.warning("SNS_TOPIC_ARN not set — skipping alert publish")
        return

    device_id = payload.get("device_id", "unknown")
    fields = ", ".join(a["field"] for a in anomalies)
    subject = f"IoT Alert: {device_id} — {fields} threshold breached"

    message = {
        "device_id": device_id,
        "timestamp": payload.get("timestamp"),
        "anomalies": anomalies,
        "raw_reading": payload,
        "alert_generated_at": datetime.now(timezone.utc).isoformat(),
        "suggested_action": "Inspect device and verify sensor calibration.",
    }

    try:
        sns_client.publish(
            TopicArn=SNS_TOPIC_ARN,
            Subject=subject[:100],
            Message=json.dumps(message, indent=2),
        )
        logger.info("SNS alert published for device %s (%d anomaly/ies)", device_id, len(anomalies))
    except ClientError as e:
        logger.error("Failed to publish SNS alert: %s", e)
        raise


def publish_cloudwatch_metric(payload: dict, anomalies: list) -> None:
    """Emit an AnomalyCount metric to CloudWatch under IoTPipeline/Alerts."""
    device_id = payload.get("device_id", "unknown")

    try:
        cloudwatch_client.put_metric_data(
            Namespace="IoTPipeline/Alerts",
            MetricData=[
                {
                    "MetricName": "AnomalyCount",
                    "Dimensions": [{"Name": "DeviceId", "Value": device_id}],
                    "Value": float(len(anomalies)),
                    "Unit": "Count",
                    "Timestamp": datetime.now(timezone.utc),
                },
            ],
        )
        logger.info("CloudWatch metric emitted for device %s: %d anomaly/ies", device_id, len(anomalies))
    except ClientError as e:
        logger.error("Failed to emit CloudWatch metric: %s", e)
