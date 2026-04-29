"""Tests for src/device_simulator.py"""
import json
from datetime import datetime, timezone
from unittest.mock import MagicMock, call, patch

import pytest

from src.device_simulator import generate_telemetry, publish_telemetry, run_simulator


class TestGenerateTelemetry:
    def test_returns_required_fields(self):
        reading = generate_telemetry("device-0001")
        for field in ("device_id", "timestamp", "temperature", "humidity", "pressure", "firmware_version"):
            assert field in reading

    def test_device_id_preserved(self):
        reading = generate_telemetry("device-0042")
        assert reading["device_id"] == "device-0042"

    def test_temperature_in_realistic_range(self):
        for _ in range(100):
            reading = generate_telemetry("d-001")
            assert -10 <= reading["temperature"] <= 100

    def test_humidity_in_range(self):
        for _ in range(100):
            reading = generate_telemetry("d-001")
            assert 0 <= reading["humidity"] <= 100

    def test_pressure_in_range(self):
        for _ in range(100):
            reading = generate_telemetry("d-001")
            assert 900 <= reading["pressure"] <= 1100

    def test_timestamp_is_iso8601(self):
        reading = generate_telemetry("d-001")
        # Should parse without error
        datetime.fromisoformat(reading["timestamp"])

    def test_anomaly_spike_injectable(self):
        """With anomaly=True the temperature should exceed the normal max."""
        spikes = [generate_telemetry("d-001", anomaly=True)["temperature"] for _ in range(20)]
        assert any(t > 44 for t in spikes)


class TestPublishTelemetry:
    def test_publish_called_with_correct_topic(self):
        mock_client = MagicMock()
        payload = generate_telemetry("device-0001")
        publish_telemetry(mock_client, "device-0001", payload)
        mock_client.put_record.assert_called_once()
        call_kwargs = mock_client.put_record.call_args[1]
        assert call_kwargs["PartitionKey"] == "device-0001"

    def test_payload_is_json_serialisable(self):
        mock_client = MagicMock()
        payload = generate_telemetry("device-0001")
        publish_telemetry(mock_client, "device-0001", payload)
        call_kwargs = mock_client.put_record.call_args[1]
        # Data should be bytes that parse as JSON
        parsed = json.loads(call_kwargs["Data"])
        assert parsed["device_id"] == "device-0001"


class TestRunSimulator:
    def test_stops_after_n_iterations(self):
        """run_simulator with max_iterations=2 should publish exactly num_devices*2 records."""
        with patch("src.device_simulator.boto3") as mock_boto3:
            mock_client = MagicMock()
            mock_boto3.client.return_value = mock_client
            run_simulator(num_devices=2, interval_seconds=0, max_iterations=2)
            assert mock_client.put_record.call_count == 4  # 2 devices × 2 iterations

    def test_uses_correct_device_ids(self):
        with patch("src.device_simulator.boto3") as mock_boto3:
            mock_client = MagicMock()
            mock_boto3.client.return_value = mock_client
            run_simulator(num_devices=3, interval_seconds=0, max_iterations=1)
            partition_keys = {c[1]["PartitionKey"] for c in mock_client.put_record.call_args_list}
            assert partition_keys == {"device-0000", "device-0001", "device-0002"}
