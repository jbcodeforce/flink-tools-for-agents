# Domain Map

The tool domains of this repository. Each domain is a Python package under `tools/` with its own glossary and a matching skill under `skills/`.

## Contexts

- [Setup](./tools/setup/GLOSSARY.md): scaffolds a **Streamhouse project** and its Confluent Cloud prerequisites
- [Flink](./tools/flink/GLOSSARY.md): generates deploy manifests and deploys Flink SQL statement groups
- [dbt](./tools/dbt/GLOSSARY.md): migrates Flink SQL DML into dbt streaming models
- [Kafka](./tools/kafka/GLOSSARY.md): manages topics and schemas, and drops stale tables
- [Skills](./skills/GLOSSARY.md): the agent skills that expose each domain's tools to harnesses

## Relationships

- **Setup → Flink, dbt, Kafka**: Setup creates the project structure the other domains operate on
- **dbt → Flink**: a dbt project is an input from which Flink generates a deploy manifest
- **Skills → Setup, Flink, dbt, Kafka**: each skill wraps the CLI tools of one domain
- **Kafka → Flink**: Kafka builds the drop manifest, and Flink drops the tables it lists
