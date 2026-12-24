# querious-kafka

Pure-Crystal Apache Kafka / Redpanda binary wire protocol client, streaming `TableProvider` source, and `RecordBatchStream` sink for [Querious](https://github.com/querious-cr/querious)—playing the role of Rust's `rdkafka` / Arroyo Kafka connector without requiring `librdkafka`.

## Features

- **Pure-Crystal Kafka wire protocol (`Kafka::Protocol` & `Kafka::Client`):** Implements Kafka binary framing, RecordBatch v2 encoding/decoding, CRC32C checksum validation, metadata, produce, fetch, SASL authentication (`SaslConfig`), and consumer-group offset APIs with zero C Kafka library dependencies.
- **Multi-partition streaming source (`Kafka::KafkaSourceTable`):** Consumes one or more partitions concurrently via `KafkaScanExec`, supporting bounded offset ranges (`start_offset` / `end_offset`, `bounded: true`) or continuous unbounded tailing with consumer group auto-commit.
- **JSON & Debezium CDC decoding:** Integrates with `querious-connectors` (`Connectors::PayloadFormat`) to decode JSON rows or Debezium CDC changelog envelopes directly into columnar `Arrow::RecordBatch`es.
- **Batched `Kafka::KafkaSink`:** Streams query results back into Kafka topics with configurable `max_batch_records` and optional `key_column` partitioning.

## Architecture / Built On

`querious-kafka` wraps the standalone [`Qard/kafka.cr`](https://github.com/Qard/kafka.cr) shard. The pure-Crystal wire protocol, `Client`, record/header structs, compression/SASL configs, and error hierarchy are re-exported as `::Kafka::*` aliases under `Querious::Kafka`, while `querious-kafka` adds the Querious streaming/bounded adapters:

- `Querious::Kafka::KafkaSourceTable` & `Querious::Kafka::KafkaScanExec` — multi-partition `TableProvider` / `ExecutionPlan` decoding Kafka messages into `Arrow::RecordBatch` streams with JSON & Debezium CDC support and consumer-group offset commits
- `Querious::Kafka::KafkaSink` — batched `RecordBatchStream` producer serializing query output rows back to Kafka topics

## Installation

Add this to your application's `shard.yml`:

```yaml
dependencies:
  querious-kafka:
    github: querious-cr/kafka
    branch: main
```

**Native prerequisites:** `libzstd-dev` and `pkg-config` (via `querious-connectors`). No `librdkafka` is required.

## Quick Example

```crystal
require "querious-kafka"

schema = Arrow::Schema.new([
  Arrow::Field.new("order_id", Arrow::DataType.int64, nullable: false),
  Arrow::Field.new("amount", Arrow::DataType.float64, nullable: false),
])

session = Querious::Session.new
session.register_table(
  "orders",
  Querious::Kafka::KafkaSourceTable.new(
    host: "127.0.0.1",
    port: 9092,
    topic: "orders",
    schema: schema,
    partitions: [0],
    bounded: true,
  )
)

batches = session.collect(session.sql("SELECT COUNT(*), SUM(amount) FROM orders"))
batches.each(&.release)
```

## Testing & Benchmarking

```bash
crystal spec
crystal spec -Dexecution_context
crystal run --release -Dexecution_context bench/benchmark.cr
```

## License

MIT
