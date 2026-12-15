# Streamhouse - Transform Tools for Agents

???- info "Version"
    Update 12/07/2026: work on intro. Add streamhouse project setup cli and skill.
    Update 12/03/2026: Add setup project and skill. 
    Creation 09/2026

This repository contains tools and skills for Agents and CLI commands for human to help working with Streamhouse projects. The reusable CLI tools and Bob/Claude agent skills supports:

* Creating streamhouse projects, define data products, define tables
* Work on deploying Flink SQL statements with REST API
* Enhance some of the dbt confluent project management
* Kafka on Confluent Cloud.

User may interact with an existing AI harness like Claude Code, Codex, IBM Bob, Pi.dev, Cursor... which itself calls LLM models and packaged tools defined in this repository. The tools exposed to the harness are also directly callable by a human via CLIs. 

<figure markdown='span'>
![](./images/hl_architecture.drawio.png)
<caption>**Figure 1: Component View**</caption>
</figure>

### Domains

The tools are in different domains: 

1. [Streamhouse project setup](setup/index.md): Verify prerequisites and scaffold a Streamhouse project
- [Flink Deploy](flink/index.md): deploy/undeploy Flink SQL statements, snapshot & streaming queries using [python confluent-sql]()
- [Manifest](manifest/index.md) — generate deployment manifests from SQL dirs or dbt projects
- [dbt flink project management](dbt/index.md) — convert Flink DML to dbt models, scaffold and manage Flink projects
- [Kafka & Schema Registry](kafka/index.md) — register schemas, manage topics and Flink tables


## Quick Start for Data Engineer

The development process follows the following activities:

![](./diagrams/streamhouse_dev_flow.drawio.png)

From Streamhouse project setup, to managing flink statement, deployment, testing, and CI/CD automation.

See the [Data engineer day-to-day practices chapter](./methodology/index.md) to use existing CLIs, and [developing with AI harness](./methodology/with_agents.md))


### Pre-requisites

* Get [uv](https://docs.astral.sh/uv/getting-started/installation/), [git](https://git-scm.com/install/)
* Clone this repository
    ```sh
    git clone https://jbcodeforce.github.io/flink-tools-for-agents
    ```
* Get an AI harness like Claude, IBM Bob, PI, Codex,...
* Link this project skills so they are known to your harness
    ```sh
    cd link-tools-for-agents
    ./scripts/link-skills.sh ~/.claude/skills   # Claude Code
    ./scripts/link-skills.sh ~/.bob/skills      # IBM Bob
    ./scripts/link-skills.sh ~/.agents/skills   # PI
    ```

!!! warning "Pre-condition"
    `CONFLUENT_CLOUD_API_KEY` and `CONFLUENT_CLOUD_API_SECRET` must be exported
    **before** running `setup-cli`. The tool will exit immediately with code 1 if
    they are missing.

## Quick Start For Data Engineers

* [Setup a streamhouse project with CLI]() or with [AI Harness and skill]()

## Quick Start For Developers

This section is for developer maintaining this repository. 

* Some basic commands:
```bash
# Install all domains
uv sync --extra all --extra dev

# Verify entry points work
uv run  uv run setup-cli    --help   
uv run flink-sql-deploy --help
uv run generate-manifest --help
uv run flink-sql-migrate-dbt --help
uv run sl-dbt --help
uv run flink-sql-cleanup --help
uv run flink-sql-register --help
```

* Running the tests:
```sh
uv run pytest -vs tools/setup/tests
uv run pytest -vs tools/flink/tests
uv run pytest -vs tools/kafka/tests
uv run pytest -vs tools/dbt/tests
```

* Using make
```bash
make install   # uv sync --extra all --extra dev
make test      # uv run pytest
make lint      # uv run ruff check .
make docs      # uv run mkdocs serve
```
