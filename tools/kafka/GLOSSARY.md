# Kafka

Manages topics and schemas on Confluent Cloud, and cleans up Flink tables that are no longer needed.

## Language

**Topic**:
A Kafka topic on the Confluent Cloud cluster. Every Flink table is backed by one.

**Schema**:
A versioned definition registered in Schema Registry that describes the structure of a **Topic**'s records.

**Connector**:
A Confluent Cloud connector that moves records between a **Topic** and an external system.

**Tableflow**:
A Confluent Cloud feature that materializes a **Topic**'s records into an Iceberg or Delta table in the data lake.

**Drop manifest**:
A JSON file listing the tables to drop, built from a topic inventory and edited by the user before use.
_Avoid_: Manifest (unqualified), cleanup file

## Relationships

- Dropping a table in Confluent Cloud also deletes its **Topic**, so a **Drop manifest** is destructive for the data too.
