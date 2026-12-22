require "kafka"
require "querious-connectors"

module Querious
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
