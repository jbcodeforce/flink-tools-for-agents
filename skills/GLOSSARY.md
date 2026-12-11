# Skills

The agent skills this repository ships so that AI harnesses can operate Streamhouse projects through the tools in each domain.

## Language

**Harness**:
An AI agent environment such as Claude Code, Bob or Pi that loads skills and runs shell commands on the user's behalf.
_Avoid_: Agent runtime, assistant

**Skill**:
A packaged set of instructions in a SKILL.md file that tells a **Harness** how to use one domain's tools, distributed from this repository.
_Avoid_: Plugin, prompt

**Installed skill**:
A copy or link of a **Skill** placed in a particular project's agent skills folder so that the **Harness** finds it while working in that project.
_Avoid_: Local skill

## Relationships

- This repository is the source of **Skills**; a **Streamhouse project** receives them as **Installed skills**.
- A project's `AGENTS.md` may reference **Installed skills**, but it does not define them.
