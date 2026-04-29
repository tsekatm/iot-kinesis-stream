##############################################################################
# Outputs
##############################################################################

output "iot_endpoint" {
  description = "IoT Core data endpoint for device connections"
  # TODO: Use a data source to look up the endpoint dynamically
  # data "aws_iot_endpoint" "current" { endpoint_type = "iot:Data-ATS" }
  value = "TODO: configure data source — see comment above"
}

output "kinesis_stream_arn" {
  description = "ARN of the Kinesis Data Stream"
  value       = aws_kinesis_stream.telemetry.arn
}

output "kinesis_stream_name" {
  description = "Name of the Kinesis Data Stream"
  value       = aws_kinesis_stream.telemetry.name
}

output "dynamodb_table_name" {
  description = "Name of the DynamoDB sensor readings table"
  value       = aws_dynamodb_table.sensor_readings.name
}

output "sns_topic_arn" {
  description = "ARN of the SNS alerts topic"
  value       = aws_sns_topic.alerts.arn
}

output "dashboard_url" {
  description = "URL of the CloudWatch dashboard"
  value       = "https://${var.aws_region}.console.aws.amazon.com/cloudwatch/home?region=${var.aws_region}#dashboards:name=${aws_cloudwatch_dashboard.iot_pipeline.dashboard_name}"
}

output "consumer_lambda_arn" {
  description = "ARN of the Kinesis consumer Lambda"
  value       = aws_lambda_function.consumer.arn
}

output "alert_lambda_arn" {
  description = "ARN of the alert handler Lambda"
  value       = aws_lambda_function.alert_handler.arn
}
