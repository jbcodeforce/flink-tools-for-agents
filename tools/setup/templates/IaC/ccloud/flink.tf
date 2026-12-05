# Flink Compute Pool
#
# When existing_flink_pool_id is null → create a new compute pool (count=1 on resource).
# When existing_flink_pool_id is set  → look up the existing pool (count=1 on data).
#
# local.flink_pool_id unifies the reference for the Flink API key managed_resource.

# ── Create path ───────────────────────────────────────────────────────────────
resource "confluent_flink_compute_pool" "pool" {
  count        = var.existing_flink_pool_id == null ? 1 : 0
  display_name = "${var.prefix}-flink-pool"
  cloud        = var.cloud_provider
  region       = var.aws_region_primary
  max_cfu      = var.flink_max_cfu

  environment {
    id = local.env_id
  }

  depends_on = [
    confluent_kafka_cluster.kcl
  ]
}

# ── Reuse path ────────────────────────────────────────────────────────────────
data "confluent_flink_compute_pool" "existing" {
  count = var.existing_flink_pool_id != null ? 1 : 0
  id    = var.existing_flink_pool_id

  environment {
    id = local.env_id
  }
}

# ── Unified reference ─────────────────────────────────────────────────────────
locals {
  flink_pool_id = var.existing_flink_pool_id != null ? data.confluent_flink_compute_pool.existing[0].id : confluent_flink_compute_pool.pool[0].id
}

# ------------------------------------------------------
# Flink API key (environment + region scoped)
# ------------------------------------------------------

data "confluent_organization" "org" {}

data "confluent_flink_region" "main" {
  cloud  = var.cloud_provider
  region = var.aws_region_primary
}

resource "confluent_service_account" "flink_runner" {
  display_name = "${var.prefix}-flink-runner"
  description  = "Owns the Flink API key and runs Flink statements"
}

resource "confluent_role_binding" "flink-runner-env-admin" {
  principal   = "User:${confluent_service_account.flink_runner.id}"
  role_name   = "EnvironmentAdmin"
  crn_pattern = local.env_resource_name
}

resource "confluent_role_binding" "flink-runner-assigner" {
  principal   = "User:${confluent_service_account.flink_runner.id}"
  role_name   = "Assigner"
  crn_pattern = "${data.confluent_organization.org.resource_name}/service-account=${confluent_service_account.flink_runner.id}"
}

resource "confluent_api_key" "flink-api-key" {
  display_name = "${var.prefix}-flink-api-key"
  description  = "Flink API Key scoped to ${var.prefix}-env / ${var.aws_region_primary}"

  owner {
    id          = confluent_service_account.flink_runner.id
    api_version = confluent_service_account.flink_runner.api_version
    kind        = confluent_service_account.flink_runner.kind
  }

  managed_resource {
    id          = data.confluent_flink_region.main.id
    api_version = data.confluent_flink_region.main.api_version
    kind        = data.confluent_flink_region.main.kind

    environment {
      id = local.env_id
    }
  }

  depends_on = [
    confluent_role_binding.flink-runner-env-admin,
    confluent_role_binding.flink-runner-assigner,
  ]
}
