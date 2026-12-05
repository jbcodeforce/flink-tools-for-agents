# Kafka Cluster and Service Accounts
#
# When existing_kafka_id is null  → create a new Kafka cluster (count=1 on resource).
# When existing_kafka_id is set   → look up the existing cluster (count=1 on data).
#
# local.kafka_id / local.kafka_rest_endpoint / local.kafka_bootstrap unify the
# reference so downstream resources (topics, API keys) don't care about the mode.

# ── Create path ───────────────────────────────────────────────────────────────
resource "confluent_kafka_cluster" "kcl" {
  count        = var.existing_kafka_id == null ? 1 : 0
  display_name = "${var.prefix}-kafka"
  availability = "SINGLE_ZONE"
  cloud        = var.cloud_provider
  region       = var.aws_region_primary
  standard {}

  environment {
    id = local.env_id
  }

  depends_on = [
    confluent_environment.env
  ]
}

# ── Reuse path ────────────────────────────────────────────────────────────────
data "confluent_kafka_cluster" "existing" {
  count = var.existing_kafka_id != null ? 1 : 0
  id    = var.existing_kafka_id

  environment {
    id = local.env_id
  }
}

# ── Unified references ────────────────────────────────────────────────────────
locals {
  kafka_id             = var.existing_kafka_id != null ? data.confluent_kafka_cluster.existing[0].id : confluent_kafka_cluster.kcl[0].id
  kafka_rest_endpoint  = var.existing_kafka_id != null ? data.confluent_kafka_cluster.existing[0].rest_endpoint : confluent_kafka_cluster.kcl[0].rest_endpoint
  kafka_bootstrap      = var.existing_kafka_id != null ? data.confluent_kafka_cluster.existing[0].bootstrap_endpoint : confluent_kafka_cluster.kcl[0].bootstrap_endpoint
  kafka_api_version    = var.existing_kafka_id != null ? data.confluent_kafka_cluster.existing[0].api_version : confluent_kafka_cluster.kcl[0].api_version
  kafka_kind           = var.existing_kafka_id != null ? data.confluent_kafka_cluster.existing[0].kind : confluent_kafka_cluster.kcl[0].kind
  kafka_rbac_crn       = var.existing_kafka_id != null ? data.confluent_kafka_cluster.existing[0].rbac_crn : confluent_kafka_cluster.kcl[0].rbac_crn
}

# ------------------------------------------------------
# Service account for Kafka cluster administration
# ------------------------------------------------------
resource "confluent_service_account" "kafka_mgr" {
  display_name = "${var.prefix}-kafka-mgr"
  description  = "Service account to manage Kafka cluster"
}

resource "confluent_role_binding" "kafka-mgr-kcluster-admin" {
  principal   = "User:${confluent_service_account.kafka_mgr.id}"
  role_name   = "CloudClusterAdmin"
  crn_pattern = local.kafka_rbac_crn
}

# ------------------------------------------------------
# API Key
# ------------------------------------------------------
resource "confluent_api_key" "kcl-kafka-api-key" {
  display_name = "${var.prefix}-kafka-api-key"
  description  = "Kafka API Key for cluster"
  owner {
    id          = confluent_service_account.kafka_mgr.id
    api_version = confluent_service_account.kafka_mgr.api_version
    kind        = confluent_service_account.kafka_mgr.kind
  }

  managed_resource {
    id          = local.kafka_id
    api_version = local.kafka_api_version
    kind        = local.kafka_kind

    environment {
      id = local.env_id
    }
  }

  depends_on = [
    confluent_service_account.kafka_mgr,
    confluent_role_binding.kafka-mgr-kcluster-admin
  ]
}
