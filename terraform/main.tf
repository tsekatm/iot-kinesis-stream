##############################################################################
# IoT Sensor Data Pipeline — Infrastructure
##############################################################################

terraform {
  required_version = ">= 1.5.0"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
  }

  # TODO: Configure remote backend (S3 + DynamoDB locking)
  # backend "s3" {
  #   bucket         = "your-terraform-state-bucket"
  #   key            = "iot-kinesis-stream/terraform.tfstate"
  #   region         = "af-south-1"
  #   dynamodb_table = "terraform-locks"
  # }
}

provider "aws" {
  region = var.aws_region
}

##############################################################################
# IoT Core
##############################################################################

resource "aws_iot_thing" "sensor" {
  name = "${var.project_name}-sensor"

  # TODO: Add thing type and attributes if needed
}

# TODO: Implement IoT certificate and attach to thing
# resource "aws_iot_certificate" "sensor_cert" {
#   active = true
# }
#
# resource "aws_iot_thing_principal_attachment" "sensor_attach" {
#   principal = aws_iot_certificate.sensor_cert.arn
#   thing     = aws_iot_thing.sensor.name
# }

resource "aws_iot_policy" "sensor_policy" {
  name = "${var.project_name}-sensor-policy"

  # TODO: Tighten this policy to least privilege
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect   = "Allow"
        Action   = [
          "iot:Publish",
          "iot:Connect",
        ]
        Resource = "*"  # TODO: Restrict to specific topic ARNs
      }
    ]
  })
}

# IoT Rule: routes MQTT messages to Kinesis
resource "aws_iot_topic_rule" "to_kinesis" {
  name        = "${replace(var.project_name, "-", "_")}_to_kinesis"
  enabled     = true
  sql         = "SELECT * FROM 'sensors/telemetry/#'"
  sql_version = "2016-03-23"

  kinesis {
    role_arn      = aws_iam_role.iot_to_kinesis_role.arn
    stream_name   = aws_kinesis_stream.telemetry.name
    partition_key = "$${topic()}"  # Partition by device topic
  }
}

##############################################################################
# Kinesis Data Stream
##############################################################################

resource "aws_kinesis_stream" "telemetry" {
  name             = "${var.project_name}-telemetry-stream"
  shard_count      = var.kinesis_shard_count
  retention_period = var.kinesis_retention_hours

  stream_mode_details {
    stream_mode = "PROVISIONED"
  }

  tags = {
    Project = var.project_name
  }
}

##############################################################################
# DynamoDB Table
##############################################################################

resource "aws_dynamodb_table" "sensor_readings" {
  name         = "${var.project_name}-sensor-readings"
  billing_mode = "PAY_PER_REQUEST"
  hash_key     = "device_id"
  range_key    = "timestamp"

  attribute {
    name = "device_id"
    type = "S"
  }

  attribute {
    name = "timestamp"
    type = "S"
  }

  # TODO: Add TTL to auto-expire old readings
  # ttl {
  #   attribute_name = "ttl"
  #   enabled        = true
  # }

  # TODO: Add GSI if query patterns require it
  #   e.g., query by timestamp across all devices

  tags = {
    Project = var.project_name
  }
}

##############################################################################
# SNS Topic (Alerts)
##############################################################################

resource "aws_sns_topic" "alerts" {
  name = "${var.project_name}-alerts"

  tags = {
    Project = var.project_name
  }
}

# TODO: Add SNS subscriptions (email, SMS, etc.)
# resource "aws_sns_topic_subscription" "email_alert" {
#   topic_arn = aws_sns_topic.alerts.arn
#   protocol  = "email"
#   endpoint  = "your-email@example.com"
# }

##############################################################################
# Lambda — Kinesis Consumer
##############################################################################

# TODO: Package Lambda code (zip or container image)
# data "archive_file" "consumer_zip" {
#   type        = "zip"
#   source_file = "${path.module}/../src/lambda_consumer.py"
#   output_path = "${path.module}/builds/lambda_consumer.zip"
# }

resource "aws_lambda_function" "consumer" {
  function_name = "${var.project_name}-consumer"
  role          = aws_iam_role.lambda_consumer_role.arn
  handler       = "lambda_consumer.handler"
  runtime       = "python3.11"
  timeout       = 60
  memory_size   = 256

  # TODO: Replace with actual packaged code
  filename         = "${path.module}/builds/lambda_consumer.zip"
  source_code_hash = ""  # TODO: Use filebase64sha256 of the zip

  environment {
    variables = {
      DYNAMODB_TABLE_NAME = aws_dynamodb_table.sensor_readings.name
      ALERT_FUNCTION_NAME = aws_lambda_function.alert_handler.function_name
    }
  }

  tags = {
    Project = var.project_name
  }
}

resource "aws_lambda_event_source_mapping" "kinesis_to_consumer" {
  event_source_arn                   = aws_kinesis_stream.telemetry.arn
  function_name                      = aws_lambda_function.consumer.arn
  starting_position                  = "LATEST"
  batch_size                         = 100
  maximum_batching_window_in_seconds = 5
  bisect_batch_on_function_error     = true
  maximum_retry_attempts             = 3

  # TODO: Configure dead-letter queue for failed batches
  # destination_config {
  #   on_failure {
  #     destination_arn = aws_sqs_queue.dlq.arn
  #   }
  # }
}

##############################################################################
# Lambda — Alert Handler
##############################################################################

resource "aws_lambda_function" "alert_handler" {
  function_name = "${var.project_name}-alert-handler"
  role          = aws_iam_role.lambda_alert_role.arn
  handler       = "alert_handler.handler"
  runtime       = "python3.11"
  timeout       = 30
  memory_size   = 128

  # TODO: Replace with actual packaged code
  filename         = "${path.module}/builds/alert_handler.zip"
  source_code_hash = ""  # TODO: Use filebase64sha256 of the zip

  environment {
    variables = {
      SNS_TOPIC_ARN          = aws_sns_topic.alerts.arn
      TEMP_THRESHOLD         = tostring(var.alert_temp_threshold)
      HUMIDITY_HIGH_THRESHOLD = tostring(var.alert_humidity_high_threshold)
      HUMIDITY_LOW_THRESHOLD  = tostring(var.alert_humidity_low_threshold)
    }
  }

  tags = {
    Project = var.project_name
  }
}

##############################################################################
# IAM Roles
##############################################################################

# --- IoT to Kinesis role ---
resource "aws_iam_role" "iot_to_kinesis_role" {
  name = "${var.project_name}-iot-kinesis-role"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "iot.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
}

resource "aws_iam_role_policy" "iot_kinesis_put" {
  name = "kinesis-put"
  role = aws_iam_role.iot_to_kinesis_role.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect   = "Allow"
      Action   = ["kinesis:PutRecord", "kinesis:PutRecords"]
      Resource = aws_kinesis_stream.telemetry.arn
    }]
  })
}

# --- Lambda Consumer role ---
resource "aws_iam_role" "lambda_consumer_role" {
  name = "${var.project_name}-lambda-consumer-role"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "lambda.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
}

resource "aws_iam_role_policy" "lambda_consumer_policy" {
  name = "consumer-permissions"
  role = aws_iam_role.lambda_consumer_role.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect   = "Allow"
        Action   = [
          "kinesis:GetRecords",
          "kinesis:GetShardIterator",
          "kinesis:DescribeStream",
          "kinesis:ListShards",
          "kinesis:ListStreams",
        ]
        Resource = aws_kinesis_stream.telemetry.arn
      },
      {
        Effect   = "Allow"
        Action   = ["dynamodb:PutItem", "dynamodb:BatchWriteItem"]
        Resource = aws_dynamodb_table.sensor_readings.arn
      },
      {
        Effect   = "Allow"
        Action   = ["lambda:InvokeFunction"]
        Resource = aws_lambda_function.alert_handler.arn
      },
      {
        Effect   = "Allow"
        Action   = [
          "logs:CreateLogGroup",
          "logs:CreateLogStream",
          "logs:PutLogEvents",
        ]
        Resource = "arn:aws:logs:*:*:*"
      }
    ]
  })
}

# --- Lambda Alert Handler role ---
resource "aws_iam_role" "lambda_alert_role" {
  name = "${var.project_name}-lambda-alert-role"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "lambda.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
}

resource "aws_iam_role_policy" "lambda_alert_policy" {
  name = "alert-permissions"
  role = aws_iam_role.lambda_alert_role.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect   = "Allow"
        Action   = ["sns:Publish"]
        Resource = aws_sns_topic.alerts.arn
      },
      {
        Effect   = "Allow"
        Action   = ["cloudwatch:PutMetricData"]
        Resource = "*"
      },
      {
        Effect   = "Allow"
        Action   = [
          "logs:CreateLogGroup",
          "logs:CreateLogStream",
          "logs:PutLogEvents",
        ]
        Resource = "arn:aws:logs:*:*:*"
      }
    ]
  })
}

##############################################################################
# CloudWatch Dashboard
##############################################################################

resource "aws_cloudwatch_dashboard" "iot_pipeline" {
  dashboard_name = "${var.project_name}-dashboard"

  # TODO: Populate dashboard widgets
  #   - Kinesis incoming records (GetRecords.IteratorAgeMilliseconds)
  #   - Lambda invocations, errors, duration
  #   - DynamoDB consumed write capacity
  #   - Custom anomaly count metric
  dashboard_body = jsonencode({
    widgets = [
      {
        type   = "metric"
        x      = 0
        y      = 0
        width  = 12
        height = 6
        properties = {
          title   = "Kinesis - Incoming Records"
          metrics = [
            ["AWS/Kinesis", "IncomingRecords", "StreamName", aws_kinesis_stream.telemetry.name]
          ]
          period = 300
          stat   = "Sum"
          region = var.aws_region
        }
      },
      {
        type   = "metric"
        x      = 12
        y      = 0
        width  = 12
        height = 6
        properties = {
          title   = "Lambda Consumer - Invocations & Errors"
          metrics = [
            ["AWS/Lambda", "Invocations", "FunctionName", aws_lambda_function.consumer.function_name],
            ["AWS/Lambda", "Errors",      "FunctionName", aws_lambda_function.consumer.function_name],
          ]
          period = 300
          stat   = "Sum"
          region = var.aws_region
        }
      }
      # TODO: Add more widgets — DynamoDB writes, alert counts, iterator age
    ]
  })
}
