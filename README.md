# [flink-tools-for-agents](https://jbcodeforce.github.io/flink-tools-for-agents)

Reusable CLI tools and Bob/Claude agent skills for managing Streamhouse projects: SQL statements, dbt confluent projects, Confluent Cloud resources. This is a human and agent first support.

## Pre-requisites

* Get uv
* Be sure to have git client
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

### Example of local environment for testing

The following figure illustrates what is used for developing and testing the skills and tools using local LLM

![](./docs/diagrams/dev_env.drawio.png)

* The current LLM is: 
* oMLX to serve model and manage k-v cache.
* Simplest harness is pi.
* Confluent Cloud account with API Key and Secret

## Get Started with Your Harness

Give your coding agent this prompt:

```sh
Help me set up my streamhouse project.

Clone https://jbcodeforce.github.io/flink-tools-for-agents into a folder called flink-tools-for-agents, cd in, and run the setup-project skill (in skills/).
```

Already cloned the repo? Ask your coding agent to run the `/setup-project` skill.

## Installation for Human

* Requires Python ≥ 3.12 and [uv](https://docs.astral.sh/uv/).
* Work from repository-root folder

```bash
# Install all domains
uv sync --extra all

# Ot install a single domain
uv sync --extra flink
uv sync --extra dbt
uv sync --extra kafka
```

## User Guides

[Read the book format](https://jbcodeforce.github.io/flink-tools-for-agents) for information about the tools/CLIs and how to use them in Skills. [Read the AGENTS file](./AGENTS.md) to review common instructions to the agents and developers.

## Configuration

All tools load credentials from environment variables or a `.env` file.
Set `CONFLUENT_ENV_FILE=/path/to/.env` to point to a custom location, or place `.env` in the repo root.

Required variables per domain are documented in each skill's `SKILL.md` file.


## License

Apache 2.0
