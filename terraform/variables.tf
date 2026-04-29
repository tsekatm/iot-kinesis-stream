##############################################################################
# Variables
##############################################################################

variable "project_name" {
  description = "Name prefix for all resources"
  type        = string
  default     = "iot-kinesis-stream"
}

variable "aws_region" {
  description = "AWS region for deployment"
  type        = string
  default     = "af-south-1"  # TODO: Change to your preferred region
}

# --- Kinesis ---

variable "kinesis_shard_count" {
  description = "Number of shards for the Kinesis Data Stream"
  type        = number
  default     = 1
  # TODO: Size based on expected throughput
  #   Each shard supports 1 MB/s or 1000 records/s ingest
}

variable "kinesis_retention_hours" {
  description = "Kinesis stream data retention period in hours"
  type        = number
  default     = 24
  # TODO: Increase for replay capability (max 8760 = 365 days)
}

# --- Alert Thresholds ---

variable "alert_temp_threshold" {
  description = "Temperature (C) above which an alert is triggered"
  type        = number
  default     = 45.0
}

variable "alert_humidity_high_threshold" {
  description = "Humidity (%) above which an alert is triggered"
  type        = number
  default     = 85.0
}

variable "alert_humidity_low_threshold" {
  description = "Humidity (%) below which an alert is triggered"
  type        = number
  default     = 20.0
}
