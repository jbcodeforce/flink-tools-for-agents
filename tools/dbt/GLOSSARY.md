# dbt

Converts Flink SQL DML into dbt streaming models and keeps their YAML in sync with SQL and Schema Registry.

## Language

**Migration**:
The conversion of Flink SQL DML files into dbt streaming models, with references rewritten to dbt refs and sources.

**Data product**:
A dbt project layout where each product groups the models and sources of one business dataset.

**Shift-left**:
The practice of pushing transformation logic from the Flink SQL DML layer into dbt models before deployment, so SQL is authored, tested and versioned early.
