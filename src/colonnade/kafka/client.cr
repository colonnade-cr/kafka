require "./protocol"

module Colonnade
  module Kafka
    # Alias for `::Kafka::Client`, the pure-Crystal Apache Kafka / Redpanda broker client.
    #
    # ```
    # client = Colonnade::Kafka::Client.new("127.0.0.1", 9092, client_id: "colonnade-app")
    # client.produce("orders", 0, [Colonnade::Kafka::KafkaRecord.new(value: %({"order_id":1}).to_slice)])
    # client.close
    # ```
    alias Client = ::Kafka::Client
  end
end
