"""
IoT Device Simulator
====================
Simulates multiple IoT sensors publishing telemetry data
(temperature, humidity, pressure) to a Kinesis Data Stream.

Publishes directly to Kinesis so the pipeline can be tested locally
without a live IoT Core endpoint. In production, the same payloads
would arrive via an IoT Core → Kinesis rule.

Usage:
    python -m src.device_simulator --devices 5 --interval 10
"""

import argparse
import json
import logging
import os
import random
import time
from datetime import datetime, timezone

import boto3
from typing import Optional

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)

KINESIS_STREAM_NAME = os.environ.get("KINESIS_STREAM_NAME", "iot-telemetry-stream")
AWS_REGION = os.environ.get("AWS_REGION", "eu-west-1")
FIRMWARE_VERSION = "1.2.0"

# Normal operating ranges
TEMP_NORMAL = (15.0, 35.0)
TEMP_SPIKE = (46.0, 60.0)     # anomaly territory (threshold is 45°C)
HUMIDITY_NORMAL = (30.0, 80.0)
HUMIDITY_HIGH_SPIKE = (86.0, 98.0)
HUMIDITY_LOW_SPIKE = (5.0, 19.0)
PRESSURE_NORMAL = (950.0, 1050.0)

# Probability of injecting an anomaly per reading (for demos)
ANOMALY_PROBABILITY = 0.05


def generate_telemetry(device_id: str, anomaly: bool = False) -> dict:
    """Generate a realistic telemetry reading.

    Normal readings follow industry-typical IoT sensor ranges.
    Anomalies are injected with `anomaly=True` for demo / testing.
    """
    if anomaly or random.random() < ANOMALY_PROBABILITY:
        temperature = round(random.uniform(*TEMP_SPIKE), 2)
        humidity_range = random.choice([HUMIDITY_HIGH_SPIKE, HUMIDITY_LOW_SPIKE])
        humidity = round(random.uniform(*humidity_range), 2)
    else:
        temperature = round(random.uniform(*TEMP_NORMAL), 2)
        humidity = round(random.uniform(*HUMIDITY_NORMAL), 2)

    pressure = round(random.uniform(*PRESSURE_NORMAL), 2)

    return {
        "device_id": device_id,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "temperature": temperature,
        "humidity": humidity,
        "pressure": pressure,
        "firmware_version": FIRMWARE_VERSION,
    }


def publish_telemetry(client, device_id: str, payload: dict) -> None:
    """Publish a telemetry payload to the Kinesis Data Stream."""
    client.put_record(
        StreamName=KINESIS_STREAM_NAME,
        Data=json.dumps(payload).encode("utf-8"),
        PartitionKey=device_id,
    )
    logger.info("Published | device=%s temp=%.1f°C humidity=%.1f%% pressure=%.1fhPa",
                device_id, payload["temperature"], payload["humidity"], payload["pressure"])


def run_simulator(num_devices: int, interval_seconds: float,
                  max_iterations: Optional[int] = None) -> None:
    """Main simulation loop.

    Args:
        num_devices:      Number of virtual devices to simulate.
        interval_seconds: Seconds to sleep between batches.
        max_iterations:   Stop after this many batches (None = run forever).
    """
    client = boto3.client("kinesis", region_name=AWS_REGION)
    device_ids = [f"device-{i:04d}" for i in range(num_devices)]

    logger.info("Starting simulator | devices=%d interval=%.1fs stream=%s",
                num_devices, interval_seconds, KINESIS_STREAM_NAME)

    iteration = 0
    try:
        while max_iterations is None or iteration < max_iterations:
            for device_id in device_ids:
                payload = generate_telemetry(device_id)
                publish_telemetry(client, device_id, payload)
            iteration += 1
            if interval_seconds > 0:
                time.sleep(interval_seconds)
    except KeyboardInterrupt:
        logger.info("Simulator stopped by user after %d iteration(s)", iteration)


def parse_args():
    parser = argparse.ArgumentParser(description="IoT Device Simulator")
    parser.add_argument("--devices", type=int, default=5, help="Number of simulated devices")
    parser.add_argument("--interval", type=float, default=10.0, help="Seconds between batches")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    run_simulator(num_devices=args.devices, interval_seconds=args.interval)
