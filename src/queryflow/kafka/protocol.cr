require "kafka"
require "queryflow-connectors"

module QueryFlow
  # Pure-Crystal Apache Kafka / Redpanda wire protocol client (re-exported from
  # `Qard/kafka.cr`), streaming/bounded `KafkaSourceTable`, and batched
  # `KafkaSink` for QueryFlow.
  #
  # ```
  # require "queryflow-kafka"
  #
  # schema = Arrow::Schema.new([
  #   Arrow::Field.new("order_id", Arrow::DataType.int64, nullable: false),
  #   Arrow::Field.new("amount", Arrow::DataType.float64, nullable: false),
  # ])
  # session = QueryFlow::Session.new
  # session.register_table(
  #   "orders",
  #   QueryFlow::Kafka::KafkaSourceTable.new(
  #     host: "127.0.0.1",
  #     port: 9092,
  #     topic: "orders",
  #     schema: schema,
  #     bounded: true,
  #   )
  # )
  # ```
  module Kafka
    # Alias for `::Kafka::ErrorCode` representing Kafka wire protocol error codes.
    alias ErrorCode = ::Kafka::ErrorCode
    # Alias for `::Kafka::Error`, the base exception for Kafka client and protocol errors.
    alias KafkaError = ::Kafka::Error
    # Alias for `::Kafka::BrokerError`, raised when a Kafka broker returns a non-zero `ErrorCode`.
    alias BrokerError = ::Kafka::BrokerError
    # Alias for `::Kafka::ProtocolError`, raised on wire-framing or response decoding failures.
    alias ProtocolError = ::Kafka::ProtocolError
    # Alias for `::Kafka::CorruptBatchError`, raised when a fetched record batch fails integrity checks.
    alias CorruptBatchError = ::Kafka::CorruptBatchError
    # Alias for `::Kafka::Header`, representing a key-value header attached to a Kafka record.
    alias KafkaHeader = ::Kafka::Header
    # Alias for `::Kafka::Record`, representing an outbound record produced to a Kafka partition.
    alias KafkaRecord = ::Kafka::Record
    # Alias for `::Kafka::FetchedRecord`, representing an inbound record fetched from a Kafka partition.
    alias FetchedRecord = ::Kafka::FetchedRecord
    # Alias for `::Kafka::Compression`, specifying the record batch compression codec.
    alias Compression = ::Kafka::Compression
    # Alias for `::Kafka::SaslConfig`, configuring SASL authentication for broker connections.
    alias SaslConfig = ::Kafka::SaslConfig
    # Alias for `::Kafka::Protocol`, exposing Kafka wire protocol constants and low-level codecs.
    alias Protocol = ::Kafka::Protocol
  end
end
