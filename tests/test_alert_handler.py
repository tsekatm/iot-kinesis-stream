"""Tests for src/alert_handler.py"""
import json
from unittest.mock import MagicMock, patch

import pytest

from src.alert_handler import detect_anomalies, handler, publish_cloudwatch_metric


@pytest.fixture
def normal_payload():
    return {
        "device_id": "device-0001",
        "timestamp": "2026-04-29T12:00:00+00:00",
        "temperature": 23.5,
        "humidity": 55.0,
        "pressure": 1013.25,
    }


@pytest.fixture
def hot_payload():
    return {
        "device_id": "device-0001",
        "timestamp": "2026-04-29T12:00:00+00:00",
        "temperature": 52.0,
        "humidity": 55.0,
        "pressure": 1013.25,
    }


@pytest.fixture
def humid_payload():
    return {
        "device_id": "device-0001",
        "timestamp": "2026-04-29T12:00:00+00:00",
        "temperature": 23.5,
        "humidity": 90.0,
        "pressure": 1013.25,
    }


class TestDetectAnomalies:
    def test_no_anomaly_for_normal_reading(self, normal_payload):
        anomalies = detect_anomalies(normal_payload)
        assert anomalies == []

    def test_high_temperature_detected(self, hot_payload):
        anomalies = detect_anomalies(hot_payload)
        fields = [a["field"] for a in anomalies]
        assert "temperature" in fields

    def test_high_temperature_anomaly_direction(self, hot_payload):
        anomalies = detect_anomalies(hot_payload)
        temp_anomaly = next(a for a in anomalies if a["field"] == "temperature")
        assert temp_anomaly["direction"] == "above"
        assert temp_anomaly["value"] == 52.0

    def test_high_humidity_detected(self, humid_payload):
        anomalies = detect_anomalies(humid_payload)
        fields = [a["field"] for a in anomalies]
        assert "humidity" in fields

    def test_low_humidity_detected(self, normal_payload):
        normal_payload["humidity"] = 10.0
        anomalies = detect_anomalies(normal_payload)
        fields = [a["field"] for a in anomalies]
        assert "humidity" in fields
        humidity_anomaly = next(a for a in anomalies if a["field"] == "humidity")
        assert humidity_anomaly["direction"] == "below"

    def test_multiple_anomalies_returned(self):
        payload = {
            "device_id": "d-001", "timestamp": "2026-04-29T12:00:00+00:00",
            "temperature": 55.0, "humidity": 92.0, "pressure": 1013.0,
        }
        anomalies = detect_anomalies(payload)
        assert len(anomalies) >= 2


class TestPublishCloudwatchMetric:
    @patch("src.alert_handler.cloudwatch_client")
    def test_put_metric_called(self, mock_cw, normal_payload):
        anomalies = [{"field": "temperature", "value": 52.0, "threshold": 45.0, "direction": "above"}]
        publish_cloudwatch_metric(normal_payload, anomalies)
        mock_cw.put_metric_data.assert_called_once()
        call_kwargs = mock_cw.put_metric_data.call_args[1]
        assert call_kwargs["Namespace"] == "IoTPipeline/Alerts"

    @patch("src.alert_handler.cloudwatch_client")
    def test_metric_value_equals_anomaly_count(self, mock_cw, normal_payload):
        anomalies = [
            {"field": "temperature", "value": 52.0, "threshold": 45.0, "direction": "above"},
            {"field": "humidity", "value": 91.0, "threshold": 85.0, "direction": "above"},
        ]
        publish_cloudwatch_metric(normal_payload, anomalies)
        metric_data = mock_cw.put_metric_data.call_args[1]["MetricData"][0]
        assert metric_data["Value"] == 2.0


class TestHandler:
    @patch("src.alert_handler.cloudwatch_client")
    @patch("src.alert_handler.sns_client")
    def test_normal_payload_no_alerts(self, mock_sns, mock_cw, normal_payload):
        result = handler(normal_payload, MagicMock())
        assert result["statusCode"] == 200
        assert result["anomalies_detected"] == 0
        mock_sns.publish.assert_not_called()

    @patch("src.alert_handler.cloudwatch_client")
    @patch("src.alert_handler.sns_client")
    @patch("src.alert_handler.SNS_TOPIC_ARN", "arn:aws:sns:eu-west-1:123456789:iot-alerts")
    def test_anomalous_payload_triggers_sns(self, mock_sns, mock_cw, hot_payload):
        result = handler(hot_payload, MagicMock())
        assert result["anomalies_detected"] >= 1
        mock_sns.publish.assert_called_once()
