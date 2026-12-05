################################################################################
# Confluent Cloud Provider Credentials
################################################################################

variable "confluent_cloud_api_key" {
  type        = string
  description = "Confluent Cloud API Key for provider authentication (or set via CONFLUENT_CLOUD_API_KEY env var)"
  default     = null
}

variable "confluent_cloud_api_secret" {
  type        = string
  description = "Confluent Cloud API Secret for provider authentication (or set via CONFLUENT_CLOUD_API_SECRET env var)"
  sensitive   = true
  default     = null
}

################################################################################
# Cloud / region (used by the Kafka cluster and Flink compute pool)
################################################################################

variable "cloud_provider" {
  type        = string
  description = "Cloud provider for the Kafka cluster and Flink compute pool"
  default     = "AWS"
}

variable "aws_region_primary" {
  type        = string
  description = "Cloud region for the Kafka cluster and Flink compute pool"
  default     = "us-west-2"
}

variable "organization_id" {
  type        = string
  description = "Confluent Cloud Organization ID"
}

variable "prefix" {
  type        = string
  description = "Short prefix for all resource names (e.g. project slug)"
}

variable "cc_sa_env_mgr" {
  type        = string
  description = "Existing Confluent Cloud service account ID used as environment manager"
}

################################################################################
# Existing resources (optional — leave null to create new)
################################################################################

variable "existing_env_id" {
  type        = string
  description = "ID of an existing Confluent Cloud environment to reuse (e.g. env-abc123). When set, Terraform looks up the environment via a data source and skips creation."
  default     = null
}

variable "existing_kafka_id" {
  type        = string
  description = "ID of an existing Kafka cluster to reuse (e.g. lkc-abc123). Requires existing_env_id. When set, Terraform looks up the cluster and skips creation."
  default     = null
}

variable "existing_flink_pool_id" {
  type        = string
  description = "ID of an existing Flink compute pool to reuse (e.g. lfcp-abc123). Requires existing_env_id. When set, Terraform looks up the pool and skips creation."
  default     = null
}

################################################################################
# Flink
################################################################################

variable "flink_max_cfu" {
  type        = number
  description = "Maximum CFUs (Confluent Flink Units) for the main Flink compute pool"
  default     = 10
}
