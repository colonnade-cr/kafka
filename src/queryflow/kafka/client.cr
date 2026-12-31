require "./protocol"

module QueryFlow
  module Kafka
    # Alias for `::Kafka::Client`, the pure-Crystal Apache Kafka / Redpanda broker client.
    #
    # ```
    # client = QueryFlow::Kafka::Client.new("127.0.0.1", 9092, client_id: "queryflow-app")
    # client.produce("orders", 0, [QueryFlow::Kafka::KafkaRecord.new(value: %({"order_id":1}).to_slice)])
    # client.close
    # ```
    alias Client = ::Kafka::Client
  end
end
