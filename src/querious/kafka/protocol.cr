require "kafka"
require "querious-connectors"

module Querious
  # Pure-Crystal Apache Kafka / Redpanda wire protocol client (re-exported from
  # `Qard/kafka.cr`), streaming/bounded `KafkaSourceTable`, and batched
  # `KafkaSink` for Querious.
  #
  # ```
  # require "querious-kafka"
  #
  # schema = Arrow::Schema.new([
  #   Arrow::Field.new("order_id", Arrow::DataType.int64, nullable: false),
  #   Arrow::Field.new("amount", Arrow::DataType.float64, nullable: false),
  # ])
  # session = Querious::Session.new
  # session.register_table(
  #   "orders",
  #   Querious::Kafka::KafkaSourceTable.new(
  #     host: "127.0.0.1",
  #     port: 9092,
  #     topic: "orders",
  #     schema: schema,
  #     bounded: true,
  #   )
  # )
  # ```
  module Kafka
    alias ErrorCode = ::Kafka::ErrorCode
    alias KafkaError = ::Kafka::Error
    alias BrokerError = ::Kafka::BrokerError
    alias ProtocolError = ::Kafka::ProtocolError
    alias CorruptBatchError = ::Kafka::CorruptBatchError
    alias KafkaHeader = ::Kafka::Header
    alias KafkaRecord = ::Kafka::Record
    alias FetchedRecord = ::Kafka::FetchedRecord
    alias Compression = ::Kafka::Compression
    alias SaslConfig = ::Kafka::SaslConfig
    alias Protocol = ::Kafka::Protocol
  end
end
