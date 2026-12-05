# Confluent Cloud Environment
#
# When existing_env_id is null  → create a new environment (count=1 on resource).
# When existing_env_id is set   → look up the existing environment (count=1 on data).
#
# A local value `env_id` resolves to whichever path is active, so all other
# resources just reference local.env_id without caring about the mode.

# ── Create path ──────────────────────────────────────────────────────────────
resource "confluent_environment" "env" {
  count        = var.existing_env_id == null ? 1 : 0
  display_name = "${var.prefix}-env"

  stream_governance {
    package = "ESSENTIALS"
  }
}

# ── Reuse path ────────────────────────────────────────────────────────────────
data "confluent_environment" "existing" {
  count = var.existing_env_id != null ? 1 : 0
  id    = var.existing_env_id
}

# ── Unified reference ─────────────────────────────────────────────────────────
locals {
  env_id           = var.existing_env_id != null ? data.confluent_environment.existing[0].id : confluent_environment.env[0].id
  env_display_name = var.existing_env_id != null ? data.confluent_environment.existing[0].display_name : confluent_environment.env[0].display_name
  env_resource_name = var.existing_env_id != null ? data.confluent_environment.existing[0].resource_name : confluent_environment.env[0].resource_name
}
