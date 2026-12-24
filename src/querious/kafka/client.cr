require "./protocol"

module Querious
  module Kafka
    # Alias for `::Kafka::Client`, the pure-Crystal Apache Kafka / Redpanda broker client.
    #
    # ```
    # client = Querious::Kafka::Client.new("127.0.0.1", 9092, client_id: "querious-app")
    # client.produce("orders", 0, [Querious::Kafka::KafkaRecord.new(value: %({"order_id":1}).to_slice)])
    # client.close
    # ```
    alias Client = ::Kafka::Client
  end
end
