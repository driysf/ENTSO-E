# 0008: Apache Kafka and JSON events with a schema file

- Status: accepted
- Date: 2026-12-14

## Context
Phase 2 streams readings from simulated smart meters and PV inverters through a broker into Iceberg. We need a broker
that runs on a laptop, a message format, and a definition of a valid event that both sides share.

## Broker: Apache Kafka
We run the official `apache/kafka` image as a single node in KRaft mode, so broker and controller share one process
and there is no ZooKeeper.

| Option | Why not, or why |
|---|---|
| Redpanda (the original plan) | Lighter and faster to start, but source-available (BSL), not open source |
| `bitnami/kafka`, `confluentinc/cp-kafka` | Third-party packaging, with no benefit here |
| **`apache/kafka`** | Apache 2.0 and published by the project itself. Managed services such as Amazon MSK run the same software |

Producers and Spark only use the Kafka protocol, so another broker would need no code change.

- One node means one replica: losing the volume loses the events. That is fine for simulated data.
- Topics are created by a one-shot service. Automatic creation is off, so that a typo in a topic name is an error.
- `meter-readings` has 6 partitions and the device ID as key, so the events of a device stay in order in one
  partition. Events are kept for 2 days, and at most 512 MB per partition. Iceberg is the long-term copy. The other
  topics are described in [ADR 0010](0010-spark-streaming.md).
- Containers connect to `kafka:9092`, programs on the host to `localhost:9094`.

## Format: JSON, described by a JSON Schema file
Events are JSON. What a valid event looks like, including units and signs, is defined in one file in the repo,
`quality/contracts/meter-reading.v1.schema.json`. The producer's tests check against it, and the Spark job will too.
A breaking change means a new file with a new version, and events carry their `schema_version`.

Two choices in the contract that are easy to get wrong:

- **Meters have two registers**, `energy_import_wh` and `energy_export_wh`, like real bidirectional meters. Both only
  increase. A single register would have to run backwards while a home exports.
- **The sign of `power_w` is seen from the home's connection to the grid**: positive means import, negative means
  export. Inverters report what they generate as a positive number, and never a negative one.

**Why not Avro or Protobuf with a schema registry?** For real devices at scale they would be the better choice: events
are smaller, and the registry can reject incompatible schema changes. Here the costs are higher than the gain:

- **Bad records would be less realistic.** With a registry client, a malformed event fails in the producer and never
  reaches the topic. We want broken JSON, missing fields and wrong types to arrive, because handling them in a
  dead-letter topic is the point of this phase.
- **Open-source Spark does not read the registry's format.** Messages start with a 5-byte header with the schema ID,
  which Spark's `from_avro` does not understand. We would have to strip it and resolve schemas ourselves, or add a
  third-party library.
- **One more service** to run and explain, for one producer and one consumer in the same repository.
- JSON can be read with any console consumer.

What we give up: JSON events are several times larger before compression, and nothing stops a producer from sending
rubbish. The consumer must validate every event. If more teams or producers appear, this decision should be revisited.

## Started separately
Streaming starts with `make stream`, not `make up`. The broker, the simulator and later Spark would otherwise use
memory and CPU all the time, also for someone who only works on the batch side.
