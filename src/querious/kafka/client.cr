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
      @coord_mutex = Mutex.new
      @group_coordinators = {} of String => Tuple(String, Int32)
      @remote_coordinators = {} of Tuple(String, Int32) => Client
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
        remotes = @coord_mutex.synchronize do
          list = @remote_coordinators.values
          @remote_coordinators.clear
          @group_coordinators.clear
          list
        end
        remotes.each do |c|
          c.close rescue nil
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

      # Creates a topic on the broker (`CreateTopics` v0).
      def create_topic(
        name : String,
        num_partitions : Int32 = 1_i32,
        replication_factor : Int16 = 1_i16,
        timeout_ms : Int32 = 5_000_i32,
        configs : Hash(String, String?) = {} of String => String?,
        ignore_already_exists : Bool = false,
      ) : Nil
        topic_req = Protocol::CreateTopicRequest.new(name, num_partitions, replication_factor, configs)
        req = Protocol::CreateTopicsRequest.new([topic_req], timeout_ms: timeout_ms)
        resp_io = send_request(Protocol::CREATE_TOPICS, Protocol::CREATE_TOPICS_VERSION, req)
        resp = Protocol::CreateTopicsResponse.decode(resp_io)

        topic_resp = resp.topics.find { |t| t.name == name }
        raise ProtocolError.new("CreateTopics response missing topic #{name.inspect}") unless topic_resp
        return if ignore_already_exists && topic_resp.error_code == Protocol::ERR_TOPIC_ALREADY_EXISTS
        check_error!(topic_resp.error_code, "CreateTopics failed for #{name.inspect}")
      end

      # Discovers the group coordinator broker for `group_id` (`FindCoordinator` v0),
      # retrying transient coordinator initialization errors (`14`, `15`, `16`).
      def find_coordinator(
        group_id : String,
        max_retries : Int32 = 10,
        retry_delay : Time::Span = 100.milliseconds,
      ) : Protocol::FindCoordinatorResponse
        req = Protocol::FindCoordinatorRequest.new(group_id)
        last_resp : Protocol::FindCoordinatorResponse? = nil

        (max_retries + 1).times do |attempt|
          resp_io = send_request(Protocol::FIND_COORDINATOR, Protocol::FIND_COORDINATOR_VERSION, req)
          resp = Protocol::FindCoordinatorResponse.decode(resp_io)
          last_resp = resp
          return resp if resp.error_code == Protocol::ERR_NONE

          if coordinator_retryable_error?(resp.error_code) && attempt < max_retries
            sleep retry_delay
            next
          end
          check_error!(resp.error_code, "FindCoordinator failed for group #{group_id.inspect}")
        end

        resp = last_resp.not_nil!
        check_error!(resp.error_code, "FindCoordinator failed for group #{group_id.inspect}")
        resp
      end

      # Encodes `records` as a Kafka RecordBatch v2 (with CRC32C) and produces them
      # to `(topic, partition)` (`Produce` v3). Returns the assigned base offset, or
      # `-1` when `acks == 0` (fire-and-forget, per Kafka wire protocol).
      def produce(
        topic : String,
        partition : Int32,
        records : Array(KafkaRecord),
        acks : Int16 = 1_i16,
        timeout_ms : Int32 = 5_000_i32,
        compression : Int16 = Protocol::RecordBatchV2::COMPRESSION_NONE,
      ) : Int64
        if records.empty?
          return list_offset(topic, partition, Protocol::LATEST_TIMESTAMP)
        end

        batch_bytes = Protocol::RecordBatchV2.encode(records, attributes: compression)
        part_data = Protocol::ProducePartitionData.new(partition, batch_bytes)
        topic_data = Protocol::ProduceTopicData.new(topic, [part_data])
        req = Protocol::ProduceRequest.new([topic_data], acks: acks, timeout_ms: timeout_ms)

        if acks == 0_i16
          send_oneway(Protocol::PRODUCE, Protocol::PRODUCE_VERSION, req)
          return -1_i64
        end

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
        records, hwm, _next_offset = fetch_partition_batch(
          topic,
          partition,
          offset,
          max_bytes: max_bytes,
          max_wait_ms: max_wait_ms,
          min_bytes: min_bytes,
        )
        {records, hwm}
      end

      # Fetches records, the partition's high watermark, and the next offset to
      # fetch (`Fetch` v4). Control batches (transaction markers) are skipped from
      # `records` while still advancing `next_offset` past them.
      def fetch_partition_batch(
        topic : String,
        partition : Int32,
        offset : Int64,
        max_bytes : Int32 = 1_048_576_i32,
        max_wait_ms : Int32 = 500_i32,
        min_bytes : Int32 = 1_i32,
      ) : Tuple(Array(FetchedRecord), Int64, Int64)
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
        next_offset = offset
        if raw = part_resp.records
          unless raw.empty?
            decoded_batches = Protocol::RecordBatchV2.decode_all(raw)
            decoded_batches.each do |batch|
              batch_next = batch.base_offset + batch.last_offset_delta.to_i64 + 1_i64
              next_offset = batch_next if batch_next > next_offset
              next if batch.control_batch?
              batch.records.each do |rec|
                # Brokers return complete batches containing base_offset <= offset; filter earlier records.
                next if rec.offset < offset
                next_offset = rec.offset + 1_i64 if (rec.offset + 1_i64) > next_offset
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

        {records, part_resp.high_watermark, next_offset}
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
      # Automatically runs `FindCoordinator` (API Key 10) and retries if the broker
      # reports coordinator not loaded / not coordinator (`14`, `15`, `16`).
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

        target = cached_coordinator_client(group_id) || self
        coordinator_resolved = false

        6.times do |attempt|
          resp_io = target.send_request_raw(Protocol::OFFSET_COMMIT, Protocol::OFFSET_COMMIT_VERSION, req)
          resp = Protocol::OffsetCommitResponse.decode(resp_io)

          topic_resp = resp.topics.find { |t| t.name == topic }
          raise ProtocolError.new("OffsetCommit response missing topic #{topic.inspect}") unless topic_resp

          part_resp = topic_resp.partitions.find { |p| p.partition_index == partition }
          raise ProtocolError.new("OffsetCommit response missing partition #{partition} for topic #{topic.inspect}") unless part_resp

          if part_resp.error_code == Protocol::ERR_NONE
            return
          end

          if coordinator_retryable_error?(part_resp.error_code) && attempt < 5
            target = resolve_coordinator_client(group_id, force_refresh: true)
            coordinator_resolved = true
            sleep 50.milliseconds if attempt > 0
            next
          end

          check_error!(part_resp.error_code, "OffsetCommit failed for group #{group_id.inspect} #{topic}[#{partition}]")
        end
      end

      # Fetches the committed consumer group offset for `(topic, partition)` (`OffsetFetch` v1).
      # Returns `-1` when no offset has been committed yet. Automatically triggers
      # `FindCoordinator` (API Key 10) when the broker has not yet loaded the group
      # coordinator (which returns empty topics or coordinator errors `14`/`15`/`16` in v1).
      def fetch_offset(group_id : String, topic : String, partition : Int32) : Int64
        topic_req = Protocol::OffsetFetchTopicRequest.new(topic, [partition])
        req = Protocol::OffsetFetchRequest.new(group_id, [topic_req])

        target = cached_coordinator_client(group_id) || self
        coordinator_resolved = false

        6.times do |attempt|
          resp_io = target.send_request_raw(Protocol::OFFSET_FETCH, Protocol::OFFSET_FETCH_VERSION, req)
          resp = Protocol::OffsetFetchResponse.decode(resp_io)

          topic_resp = resp.topics.find { |t| t.name == topic }
          part_resp = topic_resp.try { |tr| tr.partitions.find { |p| p.partition_index == partition } }

          if part_resp && part_resp.error_code == Protocol::ERR_NONE
            return part_resp.committed_offset
          end

          needs_coordinator = part_resp.nil? || coordinator_retryable_error?(part_resp.error_code)
          if needs_coordinator && attempt < 5
            if !coordinator_resolved || (part_resp && coordinator_retryable_error?(part_resp.error_code))
              target = resolve_coordinator_client(group_id, force_refresh: true)
              coordinator_resolved = true
              sleep 50.milliseconds if attempt > 0
              next
            end
            # Coordinator is already resolved and healthy; in Kafka OffsetFetch v1,
            # omitting an uncommitted topic/partition indicates no committed offset.
            return -1_i64
          end

          if part_resp
            check_error!(part_resp.error_code, "OffsetFetch failed for group #{group_id.inspect} #{topic}[#{partition}]")
          elsif coordinator_resolved
            return -1_i64
          else
            raise ProtocolError.new("OffsetFetch response missing topic #{topic.inspect}")
          end
        end

        -1_i64
      end

      protected def send_request_raw(api_key : Int16, api_version : Int16, body) : IO::Memory
        send_request(api_key, api_version, body)
      end

      private def send_oneway(api_key : Int16, api_version : Int16, body) : Nil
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
        end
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

      private def coordinator_retryable_error?(error_code : Int16) : Bool
        error_code == Protocol::ERR_COORDINATOR_LOAD_IN_PROGRESS ||
          error_code == Protocol::ERR_COORDINATOR_NOT_AVAILABLE ||
          error_code == Protocol::ERR_NOT_COORDINATOR
      end

      private def cached_coordinator_client(group_id : String) : Client?
        @coord_mutex.synchronize do
          addr = @group_coordinators[group_id]?
          return nil unless addr
          return self if addr[0] == @host && addr[1] == @port
          c = @remote_coordinators[addr]?
          c && !c.closed? ? c : nil
        end
      end

      private def resolve_coordinator_client(group_id : String, force_refresh : Bool = false) : Client
        unless force_refresh
          if cached = cached_coordinator_client(group_id)
            return cached
          end
        end

        coord = find_coordinator(group_id)
        addr = {coord.host, coord.port}

        @coord_mutex.synchronize do
          @group_coordinators[group_id] = addr
          return self if coord.host == @host && coord.port == @port

          existing = @remote_coordinators[addr]?
          if existing && !existing.closed?
            return existing
          end

          remote = Client.new(
            coord.host,
            coord.port,
            client_id: @client_id,
            connect_timeout: @connect_timeout,
            read_timeout: @read_timeout,
            write_timeout: @write_timeout,
          )
          @remote_coordinators[addr] = remote
          remote
        end
      end

      private def check_error!(error_code : Int16, context : String) : Nil
        return if error_code == Protocol::ERR_NONE
        raise KafkaError.new("#{context} (error_code=#{error_code})", error_code)
      end
    end
  end
end
