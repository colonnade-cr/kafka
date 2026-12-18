# querious-kafka

Pure-Crystal Apache Kafka / Redpanda binary wire protocol client, streaming `TableProvider` source, and `RecordBatchStream` sink for Querious—playing the role of Rust's `rdkafka` / Arroyo Kafka connector without requiring `librdkafka`.

## Features

- **Pure-Crystal Kafka wire protocol (`Kafka::Protocol` & `Kafka::Client`):** Implements Kafka binary framing, RecordBatch v2 encoding/decoding, hardware-friendly CRC32C checksum validation (`Protocol::Crc32c`), metadata, produce, fetch, and consumer-group offset APIs with zero C Kafka library dependencies.
- **Multi-partition streaming source (`Kafka::KafkaSourceTable`):** Consumes one or more partitions concurrently via `KafkaScanExec`, supporting bounded offset ranges (`start_offset` / `end_offset`, `bounded: true`) or continuous unbounded tailing with consumer group auto-commit.
- **JSON & Debezium CDC decoding:** Integrates with `querious-connectors` (`Connectors::PayloadFormat`) to decode JSON rows or Debezium CDC changelog envelopes directly into columnar `RecordBatch`es.
- **Batched `Kafka::KafkaSink`:** Streams query results back into Kafka topics with configurable `max_batch_records` and optional `key_column` partitioning.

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

schema = Querious::Columnar::Schema.new([
  Querious::Columnar::Field.new("order_id", Querious::Columnar::DataType.int64, nullable: false),
  Querious::Columnar::Field.new("amount", Querious::Columnar::DataType.float64, nullable: false),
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
