# Schema Registry
# Schema Registry is auto-provisioned with the environment when stream_governance is enabled.
# It is always looked up via a data source (regardless of whether the env is new or existing).

data "confluent_schema_registry_cluster" "sr_essentials" {
  environment {
    id = local.env_id
  }

  depends_on = [
    confluent_kafka_cluster.kcl,
    confluent_environment.env,
  ]
}

resource "confluent_api_key" "schema-registry-api-key" {
  display_name = "${var.prefix}-schema-registry-api-key"
  description  = "Schema Registry API Key owned by env_mgr service account"
  owner {
    id          = data.confluent_service_account.env_mgr.id
    api_version = data.confluent_service_account.env_mgr.api_version
    kind        = data.confluent_service_account.env_mgr.kind
  }

  managed_resource {
    id          = data.confluent_schema_registry_cluster.sr_essentials.id
    api_version = data.confluent_schema_registry_cluster.sr_essentials.api_version
    kind        = data.confluent_schema_registry_cluster.sr_essentials.kind

    environment {
      id = local.env_id
    }
  }

  depends_on = [
    data.confluent_service_account.env_mgr
  ]
}
