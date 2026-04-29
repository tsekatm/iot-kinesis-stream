# IoT Kinesis Stream Pipeline

Real-time IoT telemetry pipeline built on AWS for a telecom infrastructure monitoring use case.
Simulates networked sensors publishing temperature, humidity, and pressure readings — streaming
through Kinesis → Lambda → DynamoDB with automated anomaly detection and SNS alerting.

## Architecture

```
Device Simulator (Python)
  └── put_record → Kinesis Data Stream
                         │
                         ▼
              Lambda: Kinesis Consumer
                │  (base64 decode → validate → write)
                │
                ├──► DynamoDB (iot-sensor-readings)
                │    PK=device_id, SK=timestamp
                │
                └──► Lambda: Alert Handler (async invoke)
                              │
                              ├──► SNS Topic → Email / SMS
                              └──► CloudWatch Custom Metric
                                   (IoTPipeline/Alerts :: AnomalyCount)
```

## Tech Stack

| Component       | Technology                          |
|-----------------|-------------------------------------|
| Streaming       | Amazon Kinesis Data Streams         |
| Consumers       | AWS Lambda (Python 3.11)            |
| Storage         | Amazon DynamoDB                     |
| Alerting        | Amazon SNS                          |
| Metrics         | Amazon CloudWatch (custom namespace)|
| IaC             | Terraform                           |
| Language        | Python 3.9+                         |

## Project Structure

```
.
├── src/
│   ├── device_simulator.py   # Multi-device telemetry generator → Kinesis
│   ├── lambda_consumer.py    # Kinesis → DynamoDB + alert trigger
│   └── alert_handler.py      # Anomaly detection + SNS + CloudWatch
├── tests/
│   ├── test_device_simulator.py   # 9 unit tests
│   ├── test_alert_handler.py      # 9 unit tests
│   └── test_lambda_consumer.py    # 12 unit tests
├── terraform/
│   ├── main.tf               # Kinesis, Lambda, DynamoDB, SNS, IAM
│   ├── outputs.tf
│   └── variables.tf
└── requirements.txt
```

## Telemetry Schema

Each device publishes a JSON record with the following fields:

```json
{
  "device_id": "device-0001",
  "timestamp": "2026-04-29T12:00:00+00:00",
  "temperature": 23.5,
  "humidity": 55.0,
  "pressure": 1013.25,
  "firmware_version": "1.2.0"
}
```

## Anomaly Thresholds

| Metric      | Low Threshold | High Threshold | Action           |
|-------------|--------------|----------------|------------------|
| Temperature | —            | > 45°C         | SNS alert        |
| Humidity    | < 20%        | > 85%          | SNS alert        |

Thresholds are configurable via Lambda environment variables (`TEMP_THRESHOLD`, `HUMIDITY_HIGH_THRESHOLD`, `HUMIDITY_LOW_THRESHOLD`).

## Getting Started

### Install dependencies

```bash
pip install -r requirements.txt
```

### Run tests

```bash
python -m pytest tests/ -v
# Expected: 30 passed
```

### Deploy infrastructure

```bash
cd terraform
terraform init
terraform plan -var="aws_profile=Tebogo-personal"
terraform apply
```

### Run the device simulator

```bash
# 5 devices publishing every 10 seconds
python -m src.device_simulator --devices 5 --interval 10

# Inject guaranteed anomalies for demo (set ANOMALY_PROBABILITY in env)
ANOMALY_PROBABILITY=1.0 python -m src.device_simulator --devices 2 --interval 5
```

## Key Implementation Details

### Decimal for DynamoDB

DynamoDB rejects Python `float`. The consumer converts all numeric sensor readings
to `Decimal` before writing:

```python
item = {
    "temperature": Decimal(str(payload["temperature"])),
    "humidity":    Decimal(str(payload["humidity"])),
    "pressure":    Decimal(str(payload["pressure"])),
}
```

`Decimal(str(value))` avoids floating-point precision errors that `Decimal(float)` introduces.

### Async Alert Invocation

The consumer invokes the alert Lambda with `InvocationType="Event"` (fire-and-forget)
so it never blocks the main Kinesis processing loop:

```python
lambda_client.invoke(
    FunctionName=ALERT_FUNCTION_NAME,
    InvocationType="Event",
    Payload=json.dumps(payload).encode("utf-8"),
)
```

### Partial Batch Response

On individual record failures the consumer returns Kinesis partial batch failure
identifiers — so only the failed records are retried, not the whole batch:

```python
return {"batchItemFailures": [{"itemIdentifier": seq_number}]}
```

## Test Results

```
tests/test_device_simulator.py     9 passed
tests/test_alert_handler.py        9 passed
tests/test_lambda_consumer.py     12 passed
─────────────────────────────────────────────
Total                             30 passed
```

## AWS Resources (Terraform)

- **Kinesis Data Stream** — `iot-telemetry-stream` (1 shard, 24h retention)
- **Lambda: Consumer** — `iot-kinesis-consumer` (Kinesis ESM trigger, batch size 100)
- **Lambda: Alert Handler** — `iot-alert-handler` (invoked async by consumer)
- **DynamoDB table** — `iot-sensor-readings` (PK=`device_id`, SK=`timestamp`, on-demand billing)
- **SNS topic** — `iot-anomaly-alerts` (email subscription)
- **CloudWatch** — `IoTPipeline/Alerts` namespace, `AnomalyCount` metric per device
- **IAM roles** — least-privilege execution roles for both Lambdas

## Author

**Tebogo Tseka** — Cloud Solutions Architect & ML Engineer
[github.com/tsekatm](https://github.com/tsekatm)
