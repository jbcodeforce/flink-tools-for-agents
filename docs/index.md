# Streamhouse - Transform Tools for Agents

???- info "Version"
    Update 12/07/2026: work on intro. Add streamhouse project setup.
    
This repository contains tools and skills for Agents and CLI commands for human to help working with Streamhouse projects. The reusable CLI tools and Bob/Claude agent skills supports:

* Creating streamhouse projects, 
* Work on deploying SQL statements with REST API
* Enhance some of the dbt confluent project management
* Kafka on Confluent Cloud.

User may interact with an existing AI harness like Claude Code, Codex, IBM Bob, Pi.dev, Cursor... which itself calls LLM models and packaged tools defined in this repository. The tools exposed to the harness are also directly callable by a human. 

<figure markdown='span'>
![](./images/hl_architecture.drawio.png)
</figure>

### Domains

The tools are in different domains: 

1. [Streamhouse project setup](setup/index.md): Verify prerequisites and scaffold a Streamhouse project
- [Flink Deploy](flink/index.md): deploy/undeploy Flink SQL statements, snapshot & streaming queries using [python confluent-sql]()
- [Manifest](manifest/index.md) — generate deployment manifests from SQL dirs or dbt projects
- [dbt flink project management](dbt/index.md) — convert Flink DML to dbt models, scaffold and manage Flink projects
- [Kafka & Schema Registry](kafka/index.md) — register schemas, manage topics and Flink tables


???- info "Version - update"
    Update 12/03/2026: Add setup project and skill. 
    Creation 09/2026

## Quick Start for Data Engineer

The development process follows the following activities:

![](./diagrams/streamhouse_dev_flow.drawio.png)

See the [Data engineer day to day practices chapter.](./methodology/index.md)


## Using the Skills

See [Skills for Bob/Claude](skills/index.md) for instructions on installing and using the agent skills.



## Quick Start For Developers

This section is for developer maintaining this repository. When enhancing the code here are some basic commands:

```bash
# Install all domains
uv sync --extra all --extra dev

# Verify entry points
uv run  uv run setup-cli    --help   
uv run flink-sql-deploy --help
uv run generate-manifest --help
uv run flink-sql-migrate-dbt --help
uv run sl-dbt --help
uv run flink-sql-cleanup --help
uv run flink-sql-register --help
```

