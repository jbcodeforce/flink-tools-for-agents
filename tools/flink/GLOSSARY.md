# Flink

Deploys and tears down Flink SQL on Confluent Cloud, driven by a manifest that organises statements into groups.

## Language

**Pipeline**:
A set of interdependent **Statement**s that together deliver one streaming data workflow.

**Statement**:
A single Flink SQL command submitted to Confluent Cloud, either a one-shot command or a continuously running one.
_Avoid_: Job, query

**Statement group**:
An arbitrarily named set of **Statement**s that a user deploys or undeploys together in one action.
_Avoid_: Stage, phase, batch

**Deploy manifest**:
A JSON file that lists the **Statement group**s of a pipeline, the statements in each, and the order to deploy and undeploy them.
_Avoid_: Manifest (unqualified), deployment file

**Materialized table**:
A table whose definition carries its own continuously running query, so dropping it requires different handling than a plain table.
_Avoid_: Materialized view

**Snapshot query**:
A bounded query that returns its result and ends.
_Avoid_: Batch query

**Streaming query**:
An unbounded query that keeps emitting results until stopped.
_Avoid_: Continuous query
