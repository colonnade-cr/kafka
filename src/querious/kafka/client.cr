require "socket"
require "./protocol"

module Querious
  module Kafka
    # Thread-safe, pure-Crystal Apache Kafka / Redpanda binary wire protocol client
    # over `TCPSocket`.
    class Client
      getter host : String
      getter port : Int32
      getter client_id : String

      @socket : TCPSocket?
      @mutex = Mutex.new
      @correlation_id = 0_i32
      @closed = Atomic(Bool).new(false)
      @connect_timeout : Time::Span
      @read_timeout : Time::Span
      @write_timeout : Time::Span

      def initialize(
        @host : String,
        @port : Int32 = 9092,
        @client_id : String = "querious-kafka",
        @connect_timeout : Time::Span = 10.seconds,
        @read_timeout : Time::Span = 30.seconds,
        @write_timeout : Time::Span = 10.seconds,
      )
        sock = TCPSocket.new(@host, @port, connect_timeout: @connect_timeout)
        sock.tcp_nodelay = true
        sock.read_timeout = @read_timeout
        sock.write_timeout = @write_timeout
        @socket = sock
      end

      def closed? : Bool
        @closed.get
      end

      def close : Nil
        return if @closed.swap(true)
        sock = @socket
        @socket = nil
        sock.try do |s|
          s.close rescue nil
        end
      end

      # Queries supported broker API keys and version ranges (`ApiVersions` v0).
      def api_versions : Array(Protocol::ApiVersionRange)
        req = Protocol::ApiVersionsRequest.new
        resp_io = send_request(Protocol::API_VERSIONS, Protocol::API_VERSIONS_VERSION, req)
        resp = Protocol::ApiVersionsResponse.decode(resp_io)
        check_error!(resp.error_code, "ApiVersions failed")
        resp.api_versions
      end

      # Fetches broker and topic/partition metadata (`Metadata` v1).
      # Pass `topics: nil` to request metadata for all topics on the broker.
      def metadata(topics : Array(String)? = nil) : Protocol::MetadataResponse
        req = Protocol::MetadataRequest.new(topics)
        resp_io = send_request(Protocol::METADATA, Protocol::METADATA_VERSION, req)
        Protocol::MetadataResponse.decode(resp_io)
      end

      # Encodes `records` as a Kafka RecordBatch v2 (with CRC32C) and produces them
      # to `(topic, partition)` (`Produce` v3). Returns the assigned base offset.
      def produce(
        topic : String,
        partition : Int32,
        records : Array(KafkaRecord),
        acks : Int16 = 1_i16,
        timeout_ms : Int32 = 5_000_i32,
      ) : Int64
        if records.empty?
          return list_offset(topic, partition, Protocol::LATEST_TIMESTAMP)
        end

        batch_bytes = Protocol::RecordBatchV2.encode(records)
        part_data = Protocol::ProducePartitionData.new(partition, batch_bytes)
        topic_data = Protocol::ProduceTopicData.new(topic, [part_data])
        req = Protocol::ProduceRequest.new([topic_data], acks: acks, timeout_ms: timeout_ms)

        resp_io = send_request(Protocol::PRODUCE, Protocol::PRODUCE_VERSION, req)
        resp = Protocol::ProduceResponse.decode(resp_io)

        topic_resp = resp.responses.find { |t| t.name == topic }
        raise ProtocolError.new("Produce response missing topic #{topic.inspect}") unless topic_resp

        part_resp = topic_resp.partitions.find { |p| p.index == partition }
        raise ProtocolError.new("Produce response missing partition #{partition} for topic #{topic.inspect}") unless part_resp

        check_error!(part_resp.error_code, "Produce failed for #{topic}[#{partition}]")
        part_resp.base_offset
      end

      # Fetches records from `(topic, partition)` starting at `offset` (`Fetch` v4).
      def fetch(
        topic : String,
        partition : Int32,
        offset : Int64,
        max_bytes : Int32 = 1_048_576_i32,
        max_wait_ms : Int32 = 500_i32,
        min_bytes : Int32 = 1_i32,
      ) : Array(FetchedRecord)
        records, _hwm = fetch_with_watermark(
          topic,
          partition,
          offset,
          max_bytes: max_bytes,
          max_wait_ms: max_wait_ms,
          min_bytes: min_bytes,
        )
        records
      end

      # Fetches records and the partition's current high watermark (`Fetch` v4).
      def fetch_with_watermark(
        topic : String,
        partition : Int32,
        offset : Int64,
        max_bytes : Int32 = 1_048_576_i32,
        max_wait_ms : Int32 = 500_i32,
        min_bytes : Int32 = 1_i32,
      ) : Tuple(Array(FetchedRecord), Int64)
        part_req = Protocol::FetchPartitionRequest.new(partition, offset, max_bytes)
        topic_req = Protocol::FetchTopicRequest.new(topic, [part_req])
        req = Protocol::FetchRequest.new(
          [topic_req],
          max_wait_ms: max_wait_ms,
          min_bytes: min_bytes,
          max_bytes: max_bytes,
        )

        resp_io = send_request(Protocol::FETCH, Protocol::FETCH_VERSION, req)
        resp = Protocol::FetchResponse.decode(resp_io)

        topic_resp = resp.responses.find { |t| t.topic == topic }
        raise ProtocolError.new("Fetch response missing topic #{topic.inspect}") unless topic_resp

        part_resp = topic_resp.partitions.find { |p| p.partition_index == partition }
        raise ProtocolError.new("Fetch response missing partition #{partition} for topic #{topic.inspect}") unless part_resp

        check_error!(part_resp.error_code, "Fetch failed for #{topic}[#{partition}] at offset #{offset}")

        records = [] of FetchedRecord
        if raw = part_resp.records
          unless raw.empty?
            decoded_batches = Protocol::RecordBatchV2.decode_all(raw)
            decoded_batches.each do |batch|
              batch.records.each do |rec|
                # Brokers return complete batches containing base_offset <= offset; filter earlier records.
                next if rec.offset < offset
                records << FetchedRecord.new(
                  topic: topic,
                  partition: partition,
                  offset: rec.offset,
                  timestamp: rec.timestamp,
                  key: rec.key,
                  value: rec.value,
                  headers: rec.headers,
                )
              end
            end
          end
        end

        {records, part_resp.high_watermark}
      end

      # Queries the earliest (`-2`), latest (`-1`), or timestamp-based offset for
      # `(topic, partition)` (`ListOffsets` v1).
      def list_offset(
        topic : String,
        partition : Int32,
        timestamp : Int64 = Protocol::EARLIEST_TIMESTAMP,
      ) : Int64
        part_req = Protocol::ListOffsetsPartitionRequest.new(partition, timestamp)
        topic_req = Protocol::ListOffsetsTopicRequest.new(topic, [part_req])
        req = Protocol::ListOffsetsRequest.new([topic_req])

        resp_io = send_request(Protocol::LIST_OFFSETS, Protocol::LIST_OFFSETS_VERSION, req)
        resp = Protocol::ListOffsetsResponse.decode(resp_io)

        topic_resp = resp.topics.find { |t| t.name == topic }
        raise ProtocolError.new("ListOffsets response missing topic #{topic.inspect}") unless topic_resp

        part_resp = topic_resp.partitions.find { |p| p.partition_index == partition }
        raise ProtocolError.new("ListOffsets response missing partition #{partition} for topic #{topic.inspect}") unless part_resp

        check_error!(part_resp.error_code, "ListOffsets failed for #{topic}[#{partition}]")
        part_resp.offset
      end

      # Commits a consumer group offset for `(topic, partition)` (`OffsetCommit` v2).
      def commit_offset(
        group_id : String,
        topic : String,
        partition : Int32,
        offset : Int64,
        metadata : String? = nil,
      ) : Nil
        part_req = Protocol::OffsetCommitPartitionRequest.new(partition, offset, metadata)
        topic_req = Protocol::OffsetCommitTopicRequest.new(topic, [part_req])
        req = Protocol::OffsetCommitRequest.new(group_id, [topic_req])

        resp_io = send_request(Protocol::OFFSET_COMMIT, Protocol::OFFSET_COMMIT_VERSION, req)
        resp = Protocol::OffsetCommitResponse.decode(resp_io)

        topic_resp = resp.topics.find { |t| t.name == topic }
        raise ProtocolError.new("OffsetCommit response missing topic #{topic.inspect}") unless topic_resp

        part_resp = topic_resp.partitions.find { |p| p.partition_index == partition }
        raise ProtocolError.new("OffsetCommit response missing partition #{partition} for topic #{topic.inspect}") unless part_resp

        check_error!(part_resp.error_code, "OffsetCommit failed for group #{group_id.inspect} #{topic}[#{partition}]")
      end

      # Fetches the committed consumer group offset for `(topic, partition)` (`OffsetFetch` v1).
      # Returns `-1` when no offset has been committed yet.
      def fetch_offset(group_id : String, topic : String, partition : Int32) : Int64
        topic_req = Protocol::OffsetFetchTopicRequest.new(topic, [partition])
        req = Protocol::OffsetFetchRequest.new(group_id, [topic_req])

        resp_io = send_request(Protocol::OFFSET_FETCH, Protocol::OFFSET_FETCH_VERSION, req)
        resp = Protocol::OffsetFetchResponse.decode(resp_io)

        topic_resp = resp.topics.find { |t| t.name == topic }
        raise ProtocolError.new("OffsetFetch response missing topic #{topic.inspect}") unless topic_resp

        part_resp = topic_resp.partitions.find { |p| p.partition_index == partition }
        raise ProtocolError.new("OffsetFetch response missing partition #{partition} for topic #{topic.inspect}") unless part_resp

        check_error!(part_resp.error_code, "OffsetFetch failed for group #{group_id.inspect} #{topic}[#{partition}]")
        part_resp.committed_offset
      end

      private def send_request(api_key : Int16, api_version : Int16, body) : IO::Memory
        @mutex.synchronize do
          raise KafkaError.new("Kafka client is closed") if @closed.get
          sock = @socket
          raise KafkaError.new("Kafka client is not connected") unless sock

          @correlation_id &+= 1
          corr_id = @correlation_id

          req_io = IO::Memory.new
          Protocol::RequestHeader.new(api_key, api_version, corr_id, @client_id).encode(req_io)
          body.encode(req_io)

          Protocol::Wire.write_frame(sock, req_io.to_slice)
          resp_bytes = Protocol::Wire.read_frame(sock)
          resp_io = IO::Memory.new(resp_bytes, writable: false)
          resp_hdr = Protocol::ResponseHeader.decode(resp_io)
          unless resp_hdr.correlation_id == corr_id
            raise ProtocolError.new(
              "Kafka correlation_id mismatch: expected #{corr_id}, got #{resp_hdr.correlation_id}"
            )
          end
          resp_io
        end
      end

      private def check_error!(error_code : Int16, context : String) : Nil
        return if error_code == Protocol::ERR_NONE
        raise KafkaError.new("#{context} (error_code=#{error_code})", error_code)
      end
    end
  end
end
