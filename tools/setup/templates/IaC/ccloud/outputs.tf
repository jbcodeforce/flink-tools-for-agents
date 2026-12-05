# ------------------------------------------------------
# Environment
# ------------------------------------------------------
output "organization_id" {
  value = var.organization_id
}

output "environment_id" {
  description = "Confluent Cloud environment ID (new or existing)"
  value       = local.env_id
}

output "env_display_name" {
  description = "Environment display name (used as Flink catalog)"
  value       = local.env_display_name
}

# ------------------------------------------------------
# Kafka Cluster
# ------------------------------------------------------
output "cc_region" {
  value = var.aws_region_primary
}

output "cloud_provider" {
  value = var.cloud_provider
}

output "kafka_id" {
  description = "Kafka cluster ID (new or existing)"
  value       = local.kafka_id
}

output "kafka_bootstrap_endpoint" {
  description = "Kafka cluster bootstrap endpoint"
  value       = local.kafka_bootstrap
}

output "kafka_rest_endpoint" {
  description = "Kafka cluster REST endpoint"
  value       = local.kafka_rest_endpoint
}

output "kafka_api_key_id" {
  description = "Kafka API key ID"
  value       = confluent_api_key.kcl-kafka-api-key.id
}

output "kafka_api_key_secret" {
  description = "Kafka API key secret"
  value       = confluent_api_key.kcl-kafka-api-key.secret
  sensitive   = true
}

# ------------------------------------------------------
# Flink
# ------------------------------------------------------
output "flink_compute_pool_id" {
  description = "Flink compute pool ID (new or existing)"
  value       = local.flink_pool_id
}

output "flink_runner_sa_id" {
  description = "Service account ID that owns the Flink API key"
  value       = confluent_service_account.flink_runner.id
}

output "flink_api_key_id" {
  description = "Flink API key ID (FLINK_API_KEY)"
  value       = confluent_api_key.flink-api-key.id
}

output "flink_api_key_secret" {
  description = "Flink API key secret (FLINK_API_SECRET)"
  value       = confluent_api_key.flink-api-key.secret
  sensitive   = true
}

# ------------------------------------------------------
# Schema Registry
# ------------------------------------------------------
output "schema_registry_id" {
  description = "Schema Registry cluster ID"
  value       = data.confluent_schema_registry_cluster.sr_essentials.id
}

output "schema_registry_rest_endpoint" {
  description = "Schema Registry REST endpoint"
  value       = data.confluent_schema_registry_cluster.sr_essentials.rest_endpoint
}

output "schema_registry_api_key_id" {
  description = "Schema Registry API key ID"
  value       = confluent_api_key.schema-registry-api-key.id
}

output "schema_registry_api_key_secret" {
  description = "Schema Registry API key secret"
  value       = confluent_api_key.schema-registry-api-key.secret
  sensitive   = true
}
