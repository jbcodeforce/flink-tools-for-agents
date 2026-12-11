# dbt

Converts Flink SQL DML into dbt streaming models and keeps their YAML in sync with SQL and Schema Registry.

## Language

**Migration**:
The conversion of Flink SQL DML files into dbt streaming models, with references rewritten to dbt refs and sources.

**Data product**:
A dbt project layout where each product groups the models and sources of one business dataset.
