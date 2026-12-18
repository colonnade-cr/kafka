require "socket"
require "./spec_helper"

# In-process pure-Crystal Kafka broker speaking the real Kafka binary wire
# protocol over TCP (`ApiVersions`, `Metadata`, `Produce`, `Fetch`, `ListOffsets`,
# `OffsetCommit`, `OffsetFetch`) with RecordBatch v2 CRC32C verification.
private class MockKafkaBroker
  alias Proto = Querious::Kafka::Protocol

  struct StoredRecord
    getter offset : Int64
    getter timestamp : Int64
    getter key : Bytes?
    getter value : Bytes?
    getter headers : Array(Querious::Kafka::KafkaHeader)

    def initialize(@offset, @timestamp, @key, @value, @headers)
    end
  end

  getter host : String
  getter port : Int32

  @server : TCPServer
  @mutex = Mutex.new
  @closed = Atomic(Bool).new(false)
  @topics = {} of String => Hash(Int32, Array(StoredRecord))
  @control_offsets = {} of Tuple(String, Int32) => Set(Int64)
  @committed = {} of Tuple(String, String, Int32) => Tuple(Int64, String?)
  @discovered_groups = Set(String).new
  @clients = [] of TCPSocket
  @require_find_coordinator : Bool
  @coordinator_host : String?
  @coordinator_port : Int32?

  def initialize(
    @host : String = "127.0.0.1",
    port : Int32 = 0,
    @require_find_coordinator : Bool = false,
    @coordinator_host : String? = nil,
    @coordinator_port : Int32? = nil,
  )
    @server = TCPServer.new(@host, port)
    @port = @server.local_address.port
    spawn { accept_loop }
    Fiber.yield
  end

  def inject_control_record(topic : String, partition : Int32) : Int64
    @mutex.synchronize do
      parts = (@topics[topic] ||= {} of Int32 => Array(StoredRecord))
      log = (parts[partition] ||= [] of StoredRecord)
      off = log.size.to_i64
      log << StoredRecord.new(off, Time.utc.to_unix_ms, Bytes[0_u8, 0_u8, 0_u8, 1_u8], Bytes[0_u8, 0_u8, 0_u8, 0_u8], [] of Querious::Kafka::KafkaHeader)
      (@control_offsets[{topic, partition}] ||= Set(Int64).new).add(off)
      off
    end
  end

  def create_topic(name : String, num_partitions : Int32 = 1) : Nil
    @mutex.synchronize do
      parts = (@topics[name] ||= {} of Int32 => Array(StoredRecord))
      num_partitions.times do |p|
        parts[p] ||= [] of StoredRecord
      end
    end
  end

  def close : Nil
    return if @closed.swap(true)
    @server.close rescue nil
    @mutex.synchronize do
      @clients.each do |sock|
        sock.close rescue nil
      end
      @clients.clear
    end
  end

  private def accept_loop : Nil
    loop do
      break if @closed.get
      client = @server.accept?
      break unless client
      client.tcp_nodelay = true
      @mutex.synchronize { @clients << client }
      spawn { handle_client(client) }
    end
  rescue IO::Error | Socket::Error
  end

  private def handle_client(sock : TCPSocket) : Nil
    loop do
      break if @closed.get
      frame = Querious::Kafka::Protocol::Wire.read_frame(sock)
      req_io = IO::Memory.new(frame, writable: false)
      hdr = Querious::Kafka::Protocol::RequestHeader.decode(req_io)

      resp_io = IO::Memory.new
      Querious::Kafka::Protocol::ResponseHeader.new(hdr.correlation_id).encode(resp_io)

      case hdr.api_key
      when Querious::Kafka::Protocol::API_VERSIONS
        handle_api_versions(resp_io)
      when Querious::Kafka::Protocol::METADATA
        req = Querious::Kafka::Protocol::MetadataRequest.decode(req_io)
        handle_metadata(req, resp_io)
      when Querious::Kafka::Protocol::PRODUCE
        req = Querious::Kafka::Protocol::ProduceRequest.decode(req_io)
        handle_produce(req, resp_io)
        next if req.acks == 0_i16
      when Querious::Kafka::Protocol::FETCH
        req = Querious::Kafka::Protocol::FetchRequest.decode(req_io)
        handle_fetch(req, resp_io)
      when Querious::Kafka::Protocol::LIST_OFFSETS
        req = Querious::Kafka::Protocol::ListOffsetsRequest.decode(req_io)
        handle_list_offsets(req, resp_io)
      when Querious::Kafka::Protocol::OFFSET_COMMIT
        req = Querious::Kafka::Protocol::OffsetCommitRequest.decode(req_io)
        handle_offset_commit(req, resp_io)
      when Querious::Kafka::Protocol::OFFSET_FETCH
        req = Querious::Kafka::Protocol::OffsetFetchRequest.decode(req_io)
        handle_offset_fetch(req, resp_io)
      when Querious::Kafka::Protocol::FIND_COORDINATOR
        req = Querious::Kafka::Protocol::FindCoordinatorRequest.decode(req_io)
        handle_find_coordinator(req, resp_io)
      when Querious::Kafka::Protocol::CREATE_TOPICS
        req = Querious::Kafka::Protocol::CreateTopicsRequest.decode(req_io)
        handle_create_topics(req, resp_io)
      else
        raise Querious::Kafka::ProtocolError.new("Unsupported API key: #{hdr.api_key}")
      end

      Querious::Kafka::Protocol::Wire.write_frame(sock, resp_io.to_slice)
    end
  rescue IO::Error | Socket::Error | Querious::Kafka::ProtocolError
  ensure
    sock.close rescue nil
  end

  private def handle_api_versions(resp_io : IO) : Nil
    versions = [
      Proto::ApiVersionRange.new(Proto::PRODUCE, 0_i16, Proto::PRODUCE_VERSION),
      Proto::ApiVersionRange.new(Proto::FETCH, 0_i16, Proto::FETCH_VERSION),
      Proto::ApiVersionRange.new(Proto::LIST_OFFSETS, 0_i16, Proto::LIST_OFFSETS_VERSION),
      Proto::ApiVersionRange.new(Proto::METADATA, 0_i16, Proto::METADATA_VERSION),
      Proto::ApiVersionRange.new(Proto::OFFSET_COMMIT, 0_i16, Proto::OFFSET_COMMIT_VERSION),
      Proto::ApiVersionRange.new(Proto::OFFSET_FETCH, 0_i16, Proto::OFFSET_FETCH_VERSION),
      Proto::ApiVersionRange.new(Proto::API_VERSIONS, 0_i16, Proto::API_VERSIONS_VERSION),
    ]
    Proto::ApiVersionsResponse.new(Proto::ERR_NONE, versions).encode(resp_io)
  end

  private def handle_metadata(req : Proto::MetadataRequest, resp_io : IO) : Nil
    brokers = [Proto::BrokerMetadata.new(0_i32, @host, @port, nil)]
    topics_meta = [] of Proto::TopicMetadata

    @mutex.synchronize do
      requested = req.topics || @topics.keys
      requested.each do |topic_name|
        parts_map = (@topics[topic_name] ||= {0 => [] of StoredRecord})
        part_metas = parts_map.keys.sort.map do |p_idx|
          Proto::PartitionMetadata.new(Proto::ERR_NONE, p_idx, 0_i32, [0_i32], [0_i32])
        end
        topics_meta << Proto::TopicMetadata.new(Proto::ERR_NONE, topic_name, false, part_metas)
      end
    end

    Proto::MetadataResponse.new(brokers, 0_i32, topics_meta).encode(resp_io)
  end

  private def handle_produce(req : Proto::ProduceRequest, resp_io : IO) : Nil
    topic_resps = [] of Proto::ProduceTopicResponse

    req.topic_data.each do |td|
      part_resps = [] of Proto::ProducePartitionResponse
      td.partitions.each do |pd|
        raw = pd.records
        if raw.nil? || raw.empty?
          part_resps << Proto::ProducePartitionResponse.new(pd.index, Proto::ERR_NONE, 0_i64, -1_i64)
          next
        end

        begin
          # Decode and verify CRC32C of every incoming RecordBatch v2
          decoded_batches = Proto::RecordBatchV2.decode_all(raw)
          base_offset = @mutex.synchronize do
            parts_map = (@topics[td.name] ||= {} of Int32 => Array(StoredRecord))
            log = (parts_map[pd.index] ||= [] of StoredRecord)
            assigned_base = log.size.to_i64
            decoded_batches.each do |batch|
              batch.records.each do |rec|
                offset = log.size.to_i64
                log << StoredRecord.new(offset, rec.timestamp, rec.key, rec.value, rec.headers)
              end
            end
            assigned_base
          end
          part_resps << Proto::ProducePartitionResponse.new(pd.index, Proto::ERR_NONE, base_offset, -1_i64)
        rescue Querious::Kafka::CorruptBatchError
          part_resps << Proto::ProducePartitionResponse.new(pd.index, Proto::ERR_CORRUPT_MESSAGE, -1_i64, -1_i64)
        end
      end
      topic_resps << Proto::ProduceTopicResponse.new(td.name, part_resps)
    end

    Proto::ProduceResponse.new(topic_resps, 0_i32).encode(resp_io)
  end

  private def handle_fetch(req : Proto::FetchRequest, resp_io : IO) : Nil
    deadline = Time.instant + Math.min(req.max_wait_ms, 50).milliseconds

    # Poll briefly up to max_wait_ms if no records are currently available
    loop do
      has_data = @mutex.synchronize do
        req.topics.any? do |tr|
          parts_map = @topics[tr.topic]?
          next false unless parts_map
          tr.partitions.any? do |pr|
            log = parts_map[pr.partition]?
            log ? pr.fetch_offset < log.size.to_i64 : false
          end
        end
      end
      break if has_data || Time.instant >= deadline || @closed.get
      sleep 2.milliseconds
    end

    topic_resps = [] of Proto::FetchTopicResponse
    @mutex.synchronize do
      req.topics.each do |tr|
        parts_map = (@topics[tr.topic] ||= {} of Int32 => Array(StoredRecord))
        part_resps = [] of Proto::FetchPartitionResponse
        tr.partitions.each do |pr|
          log = (parts_map[pr.partition] ||= [] of StoredRecord)
          hwm = log.size.to_i64

          if pr.fetch_offset < 0_i64
            part_resps << Proto::FetchPartitionResponse.new(
              pr.partition,
              Proto::ERR_OFFSET_OUT_OF_RANGE,
              hwm,
              hwm,
              nil,
              nil,
            )
            next
          end

          start_idx = pr.fetch_offset.to_i32
          if start_idx >= log.size
            part_resps << Proto::FetchPartitionResponse.new(
              pr.partition,
              Proto::ERR_NONE,
              hwm,
              hwm,
              nil,
              Bytes.empty,
            )
            next
          end

          # Pack available records up to partition_max_bytes into RecordBatch v2 batch(es),
          # preserving control batch boundaries when control offsets are injected.
          ctrl_set = @control_offsets[{tr.topic, pr.partition}]?
          if ctrl_set && !ctrl_set.empty?
            out_io = IO::Memory.new
            approx_bytes = 0
            (start_idx...log.size).each do |i|
              stored = log[i]
              rec_est = 64 + (stored.key.try(&.size) || 0) + (stored.value.try(&.size) || 0)
              break if out_io.pos > 0 && (approx_bytes + rec_est) > pr.partition_max_bytes
              approx_bytes += rec_est
              attrs = ctrl_set.includes?(stored.offset) ? Proto::RecordBatchV2::CONTROL_BATCH_BIT : 0_i16
              rec = Querious::Kafka::KafkaRecord.new(
                value: stored.value,
                key: stored.key,
                headers: stored.headers,
                timestamp: stored.timestamp,
              )
              out_io.write(Proto::RecordBatchV2.encode([rec], base_offset: stored.offset, attributes: attrs))
            end
            batch_bytes = out_io.to_slice.dup
          else
            selected = [] of Querious::Kafka::KafkaRecord
            approx_bytes = 64
            base_offset = log[start_idx].offset
            (start_idx...log.size).each do |i|
              stored = log[i]
              rec_est = 32 + (stored.key.try(&.size) || 0) + (stored.value.try(&.size) || 0)
              break if !selected.empty? && (approx_bytes + rec_est) > pr.partition_max_bytes
              approx_bytes += rec_est
              selected << Querious::Kafka::KafkaRecord.new(
                value: stored.value,
                key: stored.key,
                headers: stored.headers,
                timestamp: stored.timestamp,
              )
            end
            batch_bytes = Proto::RecordBatchV2.encode(selected, base_offset: base_offset)
          end
          part_resps << Proto::FetchPartitionResponse.new(
            pr.partition,
            Proto::ERR_NONE,
            hwm,
            hwm,
            nil,
            batch_bytes,
          )
        end
        topic_resps << Proto::FetchTopicResponse.new(tr.topic, part_resps)
      end
    end

    Proto::FetchResponse.new(topic_resps, 0_i32).encode(resp_io)
  end

  private def handle_list_offsets(req : Proto::ListOffsetsRequest, resp_io : IO) : Nil
    topic_resps = [] of Proto::ListOffsetsTopicResponse

    @mutex.synchronize do
      req.topics.each do |tr|
        parts_map = (@topics[tr.name] ||= {} of Int32 => Array(StoredRecord))
        part_resps = tr.partitions.map do |pr|
          log = (parts_map[pr.partition_index] ||= [] of StoredRecord)
          offset = case pr.timestamp
                   when Proto::EARLIEST_TIMESTAMP
                     0_i64
                   when Proto::LATEST_TIMESTAMP
                     log.size.to_i64
                   else
                     found = log.find { |r| r.timestamp >= pr.timestamp }
                     found ? found.offset : log.size.to_i64
                   end
          Proto::ListOffsetsPartitionResponse.new(pr.partition_index, Proto::ERR_NONE, pr.timestamp, offset)
        end
        topic_resps << Proto::ListOffsetsTopicResponse.new(tr.name, part_resps)
      end
    end

    Proto::ListOffsetsResponse.new(topic_resps).encode(resp_io)
  end

  private def handle_offset_commit(req : Proto::OffsetCommitRequest, resp_io : IO) : Nil
    topic_resps = [] of Proto::OffsetCommitTopicResponse

    @mutex.synchronize do
      if @require_find_coordinator && !@discovered_groups.includes?(req.group_id)
        req.topics.each do |tr|
          part_resps = tr.partitions.map do |pr|
            Proto::OffsetCommitPartitionResponse.new(pr.partition_index, Proto::ERR_NOT_COORDINATOR)
          end
          topic_resps << Proto::OffsetCommitTopicResponse.new(tr.name, part_resps)
        end
      else
        req.topics.each do |tr|
          part_resps = tr.partitions.map do |pr|
            @committed[{req.group_id, tr.name, pr.partition_index}] = {pr.committed_offset, pr.committed_metadata}
            Proto::OffsetCommitPartitionResponse.new(pr.partition_index, Proto::ERR_NONE)
          end
          topic_resps << Proto::OffsetCommitTopicResponse.new(tr.name, part_resps)
        end
      end
    end

    Proto::OffsetCommitResponse.new(topic_resps).encode(resp_io)
  end

  private def handle_offset_fetch(req : Proto::OffsetFetchRequest, resp_io : IO) : Nil
    topic_resps = [] of Proto::OffsetFetchTopicResponse

    @mutex.synchronize do
      if @require_find_coordinator && !@discovered_groups.includes?(req.group_id)
        # Simulate real Redpanda OffsetFetch v1 before FindCoordinator: empty topics array
        Proto::OffsetFetchResponse.new(topic_resps).encode(resp_io)
        return
      end

      req.topics.each do |tr|
        part_resps = tr.partition_indexes.map do |p_idx|
          if entry = @committed[{req.group_id, tr.name, p_idx}]?
            Proto::OffsetFetchPartitionResponse.new(p_idx, entry[0], entry[1], Proto::ERR_NONE)
          else
            Proto::OffsetFetchPartitionResponse.new(p_idx, -1_i64, nil, Proto::ERR_NONE)
          end
        end
        topic_resps << Proto::OffsetFetchTopicResponse.new(tr.name, part_resps)
      end
    end

    Proto::OffsetFetchResponse.new(topic_resps).encode(resp_io)
  end

  private def handle_find_coordinator(req : Proto::FindCoordinatorRequest, resp_io : IO) : Nil
    @mutex.synchronize do
      @discovered_groups.add(req.key)
    end
    c_host = @coordinator_host || @host
    c_port = @coordinator_port || @port
    Proto::FindCoordinatorResponse.new(Proto::ERR_NONE, 0_i32, c_host, c_port).encode(resp_io)
  end

  private def handle_create_topics(req : Proto::CreateTopicsRequest, resp_io : IO) : Nil
    topic_resps = [] of Proto::CreateTopicResponse
    @mutex.synchronize do
      req.topics.each do |t|
        if @topics.has_key?(t.name)
          topic_resps << Proto::CreateTopicResponse.new(t.name, Proto::ERR_TOPIC_ALREADY_EXISTS)
        else
          parts = {} of Int32 => Array(StoredRecord)
          Math.max(t.num_partitions, 1).times { |p| parts[p] = [] of StoredRecord }
          @topics[t.name] = parts
          topic_resps << Proto::CreateTopicResponse.new(t.name, Proto::ERR_NONE)
        end
      end
    end
    Proto::CreateTopicsResponse.new(topic_resps).encode(resp_io)
  end
end

describe "Querious Kafka Pure-Crystal Wire Protocol, Client, Source & Sink" do
  describe "Protocol: CRC32C, ZigZag Varints & RecordBatch v2" do
    it "computes RFC 3720 CRC32C (Castagnoli) checksums accurately" do
      Querious::Kafka::Protocol::Crc32c.checksum("123456789".to_slice).should eq(0xE3069283_u32)
      Querious::Kafka::Protocol::Crc32c.checksum(Bytes.empty).should eq(0_u32)
    end

    it "round-trips ZigZag signed varint and varlong edge cases" do
      wire = Querious::Kafka::Protocol::Wire
      i32_cases = [0_i32, -1_i32, 1_i32, -2_i32, 2_i32, 63_i32, -64_i32, 127_i32, -128_i32, 100_000_i32, -100_000_i32, Int32::MAX, Int32::MIN]
      i32_cases.each do |val|
        io = IO::Memory.new
        wire.write_varint(io, val)
        io.rewind
        wire.read_varint(io).should eq(val)
      end

      i64_cases = [0_i64, -1_i64, 1_i64, -2_i64, 2_i64, 1_700_000_000_000_i64, -1_700_000_000_000_i64, Int64::MAX, Int64::MIN]
      i64_cases.each do |val|
        io = IO::Memory.new
        wire.write_varlong(io, val)
        io.rewind
        wire.read_varlong(io).should eq(val)
      end
    end

    it "encodes/decodes RecordBatch v2 with keys, values, headers, and detects CRC32C corruption" do
      recs = [
        Querious::Kafka::KafkaRecord.new(
          value: %({"id":1}),
          key: "k1",
          headers: [
            Querious::Kafka::KafkaHeader.new("source", "querious"),
            Querious::Kafka::KafkaHeader.new("empty", nil),
          ],
          timestamp: 1_700_000_000_100_i64,
        ),
        Querious::Kafka::KafkaRecord.new(
          value: nil,
          key: "k2".to_slice.dup,
          headers: [] of Querious::Kafka::KafkaHeader,
          timestamp: 1_700_000_000_250_i64,
        ),
      ]

      encoded = Querious::Kafka::Protocol::RecordBatchV2.encode(recs, base_offset: 42_i64)
      decoded = Querious::Kafka::Protocol::RecordBatchV2.decode_all(encoded)
      decoded.size.should eq(1)
      batch = decoded[0]
      batch.magic.should eq(2_i8)
      batch.base_offset.should eq(42_i64)
      batch.last_offset_delta.should eq(1_i32)
      batch.first_timestamp.should eq(1_700_000_000_100_i64)
      batch.max_timestamp.should eq(1_700_000_000_250_i64)
      batch.records.size.should eq(2)

      batch.records[0].offset.should eq(42_i64)
      batch.records[0].timestamp.should eq(1_700_000_000_100_i64)
      String.new(batch.records[0].key.not_nil!).should eq("k1")
      String.new(batch.records[0].value.not_nil!).should eq(%({"id":1}))
      batch.records[0].headers.size.should eq(2)
      batch.records[0].headers[0].key.should eq("source")
      batch.records[0].headers[0].value_string.should eq("querious")
      batch.records[0].headers[1].key.should eq("empty")
      batch.records[0].headers[1].value.should be_nil

      batch.records[1].offset.should eq(43_i64)
      batch.records[1].value.should be_nil
      String.new(batch.records[1].key.not_nil!).should eq("k2")

      # Flip one bit in the CRC-protected body and verify CorruptBatchError is raised
      corrupted = encoded.dup
      corrupted[corrupted.size - 1] ^= 0x01_u8
      expect_raises(Querious::Kafka::CorruptBatchError) do
        Querious::Kafka::Protocol::RecordBatchV2.decode_all(corrupted)
      end
    end
  end

  describe "Kafka::Client end-to-end against MockKafkaBroker" do
    it "executes api_versions, metadata, produce, fetch, list_offset, commit_offset, and fetch_offset" do
      broker = MockKafkaBroker.new
      broker.create_topic("orders", num_partitions: 2)
      client = Querious::Kafka::Client.new(broker.host, broker.port)

      begin
        # ApiVersions
        versions = client.api_versions
        api_keys = versions.map(&.api_key)
        api_keys.should contain(Querious::Kafka::Protocol::PRODUCE)
        api_keys.should contain(Querious::Kafka::Protocol::FETCH)
        api_keys.should contain(Querious::Kafka::Protocol::LIST_OFFSETS)
        api_keys.should contain(Querious::Kafka::Protocol::METADATA)
        api_keys.should contain(Querious::Kafka::Protocol::OFFSET_COMMIT)
        api_keys.should contain(Querious::Kafka::Protocol::OFFSET_FETCH)
        api_keys.should contain(Querious::Kafka::Protocol::API_VERSIONS)

        # Metadata
        meta = client.metadata(["orders"])
        meta.brokers.size.should eq(1)
        meta.brokers[0].port.should eq(broker.port)
        meta.topics.size.should eq(1)
        meta.topics[0].name.should eq("orders")
        meta.topics[0].partitions.size.should eq(2)

        # Initial ListOffsets
        client.list_offset("orders", 0, -2_i64).should eq(0_i64)
        client.list_offset("orders", 0, -1_i64).should eq(0_i64)

        # Produce two batches
        b1 = client.produce("orders", 0, [
          Querious::Kafka::KafkaRecord.new(
            value: "msg-0",
            key: "k0",
            headers: [Querious::Kafka::KafkaHeader.new("trace", "abc")],
          ),
          Querious::Kafka::KafkaRecord.new(value: "msg-1", key: "k1"),
        ])
        b1.should eq(0_i64)

        b2 = client.produce("orders", 0, [
          Querious::Kafka::KafkaRecord.new(value: "msg-2", key: "k2"),
        ])
        b2.should eq(2_i64)

        client.list_offset("orders", 0, -2_i64).should eq(0_i64)
        client.list_offset("orders", 0, -1_i64).should eq(3_i64)

        # Fetch from offset 0
        all = client.fetch("orders", 0, 0_i64)
        all.size.should eq(3)
        all.map(&.offset).should eq([0_i64, 1_i64, 2_i64])
        all.map(&.value_string).should eq(["msg-0", "msg-1", "msg-2"])
        all[0].key_string.should eq("k0")
        all[0].headers.size.should eq(1)
        all[0].headers[0].key.should eq("trace")
        all[0].headers[0].value_string.should eq("abc")

        # Fetch starting mid-log at offset 1
        tail = client.fetch("orders", 0, 1_i64)
        tail.map(&.offset).should eq([1_i64, 2_i64])
        tail.map(&.value_string).should eq(["msg-1", "msg-2"])

        # OffsetFetch before commit returns -1, then OffsetCommit + OffsetFetch round-trips
        client.fetch_offset("analytics-group", "orders", 0).should eq(-1_i64)
        client.commit_offset("analytics-group", "orders", 0, 2_i64, metadata: "checkpoint-1")
        client.fetch_offset("analytics-group", "orders", 0).should eq(2_i64)
      ensure
        client.close
        broker.close
      end
    end
  end

  describe "KafkaSink & KafkaSourceTable SQL Integration" do
    it "writes SQL query results via KafkaSink and reads them back into SQL via KafkaSourceTable" do
      with_checked_pool do |pool|
        broker = MockKafkaBroker.new
        broker.create_topic("sales_topic", num_partitions: 1)
        client = Querious::Kafka::Client.new(broker.host, broker.port)

        begin
          schema = Querious::Columnar::Schema.new([
            Querious::Columnar::Field.new("id", Querious::Columnar::DataType.int64, nullable: false),
            Querious::Columnar::Field.new("region", Querious::Columnar::DataType.utf8_view, nullable: false),
            Querious::Columnar::Field.new("amount", Querious::Columnar::DataType.float64, nullable: false),
          ])

          src_batch = Querious::Connectors::NdjsonCodec.parse_lines([
            %({"id":1,"region":"east","amount":10.5}),
            %({"id":2,"region":"west","amount":25.0}),
            %({"id":3,"region":"east","amount":19.5}),
            %({"id":4,"region":"north","amount":5.0}),
          ], schema, pool)
          raw_table = Querious::MemoryTable.new(schema, [src_batch])

          begin
            session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
            session.register_table("raw_sales", raw_table)

            # Stream filtered SQL query results into Kafka via KafkaSink
            sink_stream = session.execute_stream(
              session.sql("SELECT id, region, amount FROM raw_sales WHERE amount >= 10.0 ORDER BY id")
            )
            written = Querious::Kafka::KafkaSink.write_stream(
              sink_stream,
              client,
              "sales_topic",
              partition: 0,
              max_batch_records: 2,
              key_column: "region",
            )
            written.should eq(3_i64)

            # Verify keys were written to Kafka
            raw_fetched = client.fetch("sales_topic", 0, 0_i64)
            raw_fetched.size.should eq(3)
            raw_fetched.map(&.key_string).should eq(["east", "west", "east"])

            # Register bounded KafkaSourceTable and query with SQL GROUP BY + projection pushdown
            kafka_tbl = Querious::Kafka::KafkaSourceTable.new(
              host: broker.host,
              port: broker.port,
              topic: "sales_topic",
              schema: schema,
              bounded: true,
              group_id: "sales-sql-group",
            )
            kafka_tbl.boundedness.should eq(Querious::Boundedness::Bounded)
            session.register_table("kafka_sales", kafka_tbl)

            agg_plan = session.sql("SELECT region, SUM(amount) AS total FROM kafka_sales GROUP BY region ORDER BY region")
            session.create_physical_plan(agg_plan).explain.should contain("projection=[")

            batches = session.collect(agg_plan)
            regions = [] of String
            totals = [] of Float64
            begin
              batches.each do |b|
                r_col = b["region"].as(Querious::Columnar::Utf8ViewArray)
                t_col = b["total"].as(Querious::Columnar::Float64Array)
                b.row_count.times do |i|
                  regions << r_col[i].not_nil!
                  totals << t_col[i].not_nil!
                end
              end
            ensure
              batches.each(&.release)
            end

            regions.should eq(["east", "west"])
            totals.should eq([30.0, 25.0])

            # Consumer group offset should have been auto-committed to 3
            client.fetch_offset("sales-sql-group", "sales_topic", 0).should eq(3_i64)

            # Produce 1 more record and verify resuming via group_id reads ONLY the new record!
            client.produce("sales_topic", 0, [
              Querious::Kafka::KafkaRecord.new(value: %({"id":5,"region":"south","amount":99.0})),
            ])

            resumed_tbl = Querious::Kafka::KafkaSourceTable.new(
              client: client,
              topic: "sales_topic",
              schema: schema,
              bounded: true,
              group_id: "sales-sql-group",
            )
            session.register_table("kafka_sales_resumed", resumed_tbl)

            resumed_batches = session.collect(session.sql("SELECT id, region, amount FROM kafka_sales_resumed"))
            resumed_ids = [] of Int64
            begin
              resumed_batches.each do |b|
                id_col = b["id"].as(Querious::Columnar::Int64Array)
                b.row_count.times { |i| resumed_ids << id_col[i].not_nil! }
              end
            ensure
              resumed_batches.each(&.release)
            end

            resumed_ids.should eq([5_i64])
            client.fetch_offset("sales-sql-group", "sales_topic", 0).should eq(4_i64)
          ensure
            raw_table.release
          end
        ensure
          client.close
          broker.close
        end
      end
    end

    it "streams unbounded Kafka records across multiple partitions and handles SQL LIMIT cancellation cleanly" do
      with_checked_pool do |pool|
        broker = MockKafkaBroker.new
        broker.create_topic("ticks", num_partitions: 2)
        producer = Querious::Kafka::Client.new(broker.host, broker.port)

        begin
          tick_schema = Querious::Columnar::Schema.new([
            Querious::Columnar::Field.new("seq", Querious::Columnar::DataType.int64, nullable: false),
            Querious::Columnar::Field.new("val", Querious::Columnar::DataType.int64, nullable: false),
          ])

          # Multi-partition bounded scan across partitions 0 and 1
          producer.produce("ticks", 0, [
            Querious::Kafka::KafkaRecord.new(value: %({"seq":1,"val":10})),
            Querious::Kafka::KafkaRecord.new(value: %({"seq":3,"val":30})),
          ])
          producer.produce("ticks", 1, [
            Querious::Kafka::KafkaRecord.new(value: %({"seq":2,"val":20})),
            Querious::Kafka::KafkaRecord.new(value: %({"seq":4,"val":40})),
          ])

          session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
          multi_tbl = Querious::Kafka::KafkaSourceTable.new(
            host: broker.host,
            port: broker.port,
            topic: "ticks",
            schema: tick_schema,
            partitions: [0, 1],
            bounded: true,
          )
          session.register_table("multi_ticks", multi_tbl)

          multi_batches = session.collect(session.sql("SELECT SUM(val) AS total FROM multi_ticks"))
          begin
            multi_batches.size.should eq(1)
            multi_batches[0]["total"].as(Querious::Columnar::Int64Array)[0].should eq(100_i64)
          ensure
            multi_batches.each(&.release)
          end

          # Unbounded live tail on a fresh topic with async producer + SQL LIMIT
          broker.create_topic("live_ticks", num_partitions: 1)
          live_tbl = Querious::Kafka::KafkaSourceTable.new(
            host: broker.host,
            port: broker.port,
            topic: "live_ticks",
            schema: tick_schema,
            bounded: false,
            poll_interval: 5.milliseconds,
          )
          live_tbl.boundedness.should eq(Querious::Boundedness::Unbounded)
          session.register_table("live_ticks", live_tbl)

          spawn do
            1_i64.upto(10_i64) do |i|
              sleep 5.milliseconds
              break if producer.closed?
              producer.produce("live_ticks", 0, [
                Querious::Kafka::KafkaRecord.new(value: %({"seq":#{i},"val":#{i * 10}})),
              ]) rescue break
            end
          end

          live_batches = session.collect(session.sql("SELECT seq, val FROM live_ticks LIMIT 4"))
          seqs = [] of Int64
          begin
            live_batches.each do |b|
              s_col = b["seq"].as(Querious::Columnar::Int64Array)
              b.row_count.times { |i| seqs << s_col[i].not_nil! }
            end
          ensure
            live_batches.each(&.release)
          end

          seqs.should eq([1_i64, 2_i64, 3_i64, 4_i64])
        ensure
          producer.close
          broker.close
        end
      end
    end
  end

  describe "Debezium CDC over Kafka into SQL EMIT CHANGES + MaterializedView" do
    orders_schema = Querious::Columnar::Schema.new([
      Querious::Columnar::Field.new("id", Querious::Columnar::DataType.int64, nullable: false),
      Querious::Columnar::Field.new("region", Querious::Columnar::DataType.utf8_view, nullable: false),
      Querious::Columnar::Field.new("amount", Querious::Columnar::DataType.float64, nullable: false),
    ])

    it "streams Debezium c/r/u/d events from Kafka into SQL GROUP BY EMIT CHANGES and MaterializedView" do
      with_checked_pool do |pool|
        broker = MockKafkaBroker.new
        broker.create_topic("dbserver1.public.orders", num_partitions: 1)
        producer = Querious::Kafka::Client.new(broker.host, broker.port)

        begin
          # Produce Debezium snapshot read, inserts (direct & Kafka Connect envelope),
          # in-place update, cross-region update, and delete
          cdc_events = [
            %({"op":"r","before":null,"after":{"id":1,"region":"east","amount":10.0},"ts_ms":1000}),
            %({"schema":{"type":"struct"},"payload":{"op":"c","before":null,"after":{"id":2,"region":"west","amount":50.0},"ts_ms":1001}}),
            %({"op":"c","before":null,"after":{"id":3,"region":"east","amount":25.0},"ts_ms":1002}),
            %({"op":"u","before":{"id":1,"region":"east","amount":10.0},"after":{"id":1,"region":"east","amount":40.0},"ts_ms":1003}),
            %({"op":"u","before":{"id":2,"region":"west","amount":50.0},"after":{"id":2,"region":"east","amount":50.0},"ts_ms":1004}),
            %({"op":"d","before":{"id":3,"region":"east","amount":25.0},"after":null,"ts_ms":1005}),
          ]

          producer.produce(
            "dbserver1.public.orders",
            0,
            cdc_events.map { |json| Querious::Kafka::KafkaRecord.new(value: json) },
          ).should eq(0_i64)

          ctx = Fiber::ExecutionContext::Parallel.new("kafka-cdc-mv", maximum: 2)
          session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool, execution_context: ctx))

          cdc_table = Querious::Kafka::KafkaSourceTable.new(
            host: broker.host,
            port: broker.port,
            topic: "dbserver1.public.orders",
            schema: orders_schema,
            format: Querious::Connectors::PayloadFormat::DebeziumCdc,
            bounded: true,
          )
          session.register_table("kafka_cdc_orders", cdc_table)

          sql = <<-SQL
            SELECT region, SUM(amount) AS total, COUNT(*) AS cnt
            FROM kafka_cdc_orders
            GROUP BY region
            EMIT CHANGES
          SQL

          stream = session.execute_stream(session.sql(sql))
          mv = Querious::MaterializedView.new(stream.schema)
          mv.consume(stream)

          # west was completely retracted; east retains id=1 (40.0) + id=2 (50.0) = 90.0, cnt = 2
          mv.row_count.should eq(1_i64)
          mv.rows.should eq([
            {"region" => "east", "total" => 90.0, "cnt" => 2_i64},
          ])
        ensure
          producer.close
          broker.close
        end
      end
    end

    it "streams live unbounded Debezium CDC events over Kafka into MaterializedView until end_offset" do
      with_checked_pool do |pool|
        broker = MockKafkaBroker.new
        broker.create_topic("live_cdc_orders", num_partitions: 1)
        producer = Querious::Kafka::Client.new(broker.host, broker.port)

        begin
          ctx = Fiber::ExecutionContext::Parallel.new("kafka-live-cdc", maximum: 2)
          session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool, execution_context: ctx))

          cdc_table = Querious::Kafka::KafkaSourceTable.new(
            host: broker.host,
            port: broker.port,
            topic: "live_cdc_orders",
            schema: orders_schema,
            format: Querious::Connectors::PayloadFormat::DebeziumCdc,
            start_offset: 0_i64,
            end_offset: 3_i64,
            poll_interval: 5.milliseconds,
          )
          session.register_table("live_cdc_orders", cdc_table)

          spawn do
            sleep 5.milliseconds
            producer.produce("live_cdc_orders", 0, [
              Querious::Kafka::KafkaRecord.new(value: %({"op":"c","before":null,"after":{"id":10,"region":"eu","amount":100.0}})),
            ])
            sleep 5.milliseconds
            producer.produce("live_cdc_orders", 0, [
              Querious::Kafka::KafkaRecord.new(value: %({"op":"u","before":{"id":10,"region":"eu","amount":100.0},"after":{"id":10,"region":"eu","amount":125.0}})),
              Querious::Kafka::KafkaRecord.new(value: %({"op":"c","before":null,"after":{"id":11,"region":"eu","amount":25.0}})),
            ])
          end

          stream = session.execute_stream(
            session.sql("SELECT region, SUM(amount) AS total, COUNT(*) AS cnt FROM live_cdc_orders GROUP BY region EMIT CHANGES")
          )
          mv = Querious::MaterializedView.new(stream.schema)
          mv.consume(stream)

          mv.row_count.should eq(1_i64)
          mv.rows.should eq([
            {"region" => "eu", "total" => 150.0, "cnt" => 2_i64},
          ])
        ensure
          producer.close
          broker.close
        end
      end
    end

    it "stops an unbounded Kafka Debezium CDC stream cleanly via CancellationToken with zero leaks" do
      with_checked_pool do |pool|
        broker = MockKafkaBroker.new
        broker.create_topic("unbounded_cdc", num_partitions: 1)
        producer = Querious::Kafka::Client.new(broker.host, broker.port)

        begin
          producer.produce("unbounded_cdc", 0, [
            Querious::Kafka::KafkaRecord.new(value: %({"op":"c","before":null,"after":{"id":1,"region":"apac","amount":42.0}})),
          ])

          session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
          cdc_table = Querious::Kafka::KafkaSourceTable.new(
            host: broker.host,
            port: broker.port,
            topic: "unbounded_cdc",
            schema: orders_schema,
            format: Querious::Connectors::PayloadFormat::DebeziumCdc,
            bounded: false,
            poll_interval: 5.milliseconds,
          )
          cdc_table.boundedness.should eq(Querious::Boundedness::Unbounded)
          session.register_table("unbounded_cdc", cdc_table)

          cancel = Querious::CancellationToken.new
          stream = session.execute_stream(
            session.sql("SELECT region, SUM(amount) AS total FROM unbounded_cdc GROUP BY region EMIT CHANGES"),
            cancellation: cancel,
          )
          mv = Querious::MaterializedView.new(stream.schema)
          begin
            # Read first changelog batch, then cancel and close stream cleanly
            msg = stream.next_message
            msg.is_a?(Querious::Columnar::RecordBatch).should be_true
            batch = msg.as(Querious::Columnar::RecordBatch)
            begin
              mv.apply_batch(batch)
            ensure
              batch.release
            end
            cancel.cancel
          ensure
            stream.close
          end

          mv.rows.should eq([{"region" => "apac", "total" => 42.0}])
        ensure
          producer.close
          broker.close
        end
      end
    end
  end

  describe "Real-Broker Wire Protocol Regressions (Gzip, FindCoordinator, CreateTopics, acks=0, Control Batches)" do
    it "encodes and decodes gzip-compressed RecordBatch v2 batches with CRC32C verification" do
      recs = [
        Querious::Kafka::KafkaRecord.new(
          value: ("compressed-payload-" * 30) + "-0",
          key: "gk0",
          headers: [Querious::Kafka::KafkaHeader.new("codec", "gzip")],
          timestamp: 1_700_000_001_000_i64,
        ),
        Querious::Kafka::KafkaRecord.new(
          value: ("compressed-payload-" * 30) + "-1",
          key: "gk1",
          timestamp: 1_700_000_002_000_i64,
        ),
      ]

      raw_encoded = Querious::Kafka::Protocol::RecordBatchV2.encode(recs, base_offset: 10_i64)
      gzip_encoded = Querious::Kafka::Protocol::RecordBatchV2.encode(
        recs,
        base_offset: 10_i64,
        attributes: Querious::Kafka::Protocol::RecordBatchV2::COMPRESSION_GZIP,
      )
      gzip_encoded.size.should be < raw_encoded.size

      decoded = Querious::Kafka::Protocol::RecordBatchV2.decode_all(gzip_encoded)
      decoded.size.should eq(1)
      decoded[0].compression_codec.should eq(Querious::Kafka::Protocol::RecordBatchV2::COMPRESSION_GZIP)
      decoded[0].control_batch?.should be_false
      decoded[0].records.size.should eq(2)
      String.new(decoded[0].records[0].key.not_nil!).should eq("gk0")
      String.new(decoded[0].records[0].value.not_nil!).should eq(("compressed-payload-" * 30) + "-0")
      decoded[0].records[0].headers[0].value_string.should eq("gzip")
      String.new(decoded[0].records[1].value.not_nil!).should eq(("compressed-payload-" * 30) + "-1")

      # Corrupting a byte inside compressed body must fail CRC32C check
      bad = gzip_encoded.dup
      bad[bad.size - 1] ^= 0xFF_u8
      expect_raises(Querious::Kafka::CorruptBatchError) do
        Querious::Kafka::Protocol::RecordBatchV2.decode_all(bad)
      end
    end

    it "auto-discovers group coordinator on cold broker OffsetFetch/OffsetCommit and routes across brokers" do
      coord_broker = MockKafkaBroker.new
      bootstrap_broker = MockKafkaBroker.new(
        require_find_coordinator: true,
        coordinator_host: coord_broker.host,
        coordinator_port: coord_broker.port,
      )
      client = Querious::Kafka::Client.new(bootstrap_broker.host, bootstrap_broker.port)

      begin
        # Cold broker returns empty topics on OffsetFetch v1 -> Client triggers FindCoordinator -> routes to coord_broker!
        client.fetch_offset("cold-group", "events", 0).should eq(-1_i64)
        client.commit_offset("cold-group", "events", 0, 42_i64, metadata: "ok")
        client.fetch_offset("cold-group", "events", 0).should eq(42_i64)

        # Also test cold commit_offset first (ERR_NOT_COORDINATOR -> FindCoordinator -> retry)
        client.commit_offset("cold-commit-first", "events", 0, 99_i64)
        client.fetch_offset("cold-commit-first", "events", 0).should eq(99_i64)
      ensure
        client.close
        bootstrap_broker.close
        coord_broker.close
      end
    end

    it "supports CreateTopics (API Key 19), acks=0 one-way Produce without desync, and skipping control batches" do
      with_checked_pool do |pool|
        broker = MockKafkaBroker.new
        client = Querious::Kafka::Client.new(broker.host, broker.port)

        begin
          # CreateTopics
          client.create_topic("created_topic", num_partitions: 2, replication_factor: 1_i16)
          expect_raises(Querious::Kafka::KafkaError) do
            client.create_topic("created_topic", num_partitions: 2)
          end
          client.create_topic("created_topic", num_partitions: 2, ignore_already_exists: true)

          meta = client.metadata(["created_topic"])
          meta.topics[0].partitions.size.should eq(2)

          # acks=0 fire-and-forget returns -1 and does not desync subsequent RPCs on same connection
          client.produce(
            "created_topic",
            0,
            [Querious::Kafka::KafkaRecord.new(value: %({"id":1}))],
            acks: 0_i16,
          ).should eq(-1_i64)

          # Wait briefly for broker to ingest acks=0 frame, then verify normal RPC works cleanly
          fetched = [] of Querious::Kafka::FetchedRecord
          20.times do
            fetched = client.fetch("created_topic", 0, 0_i64)
            break unless fetched.empty?
            sleep 5.milliseconds
          end
          fetched.size.should eq(1)
          fetched[0].value_string.should eq(%({"id":1}))

          # Inject a transactional control batch at offset 1, followed by a real JSON record at offset 2
          broker.inject_control_record("created_topic", 0).should eq(1_i64)
          client.produce(
            "created_topic",
            0,
            [Querious::Kafka::KafkaRecord.new(value: %({"id":2}))],
            compression: Querious::Kafka::Protocol::RecordBatchV2::COMPRESSION_GZIP,
          ).should eq(2_i64)

          # Fetch starting at offset 1 (the control batch) must skip it and return offset 2
          recs, hwm, next_off = client.fetch_partition_batch("created_topic", 0, 1_i64)
          hwm.should eq(3_i64)
          next_off.should eq(3_i64)
          recs.map(&.offset).should eq([2_i64])

          # KafkaSourceTable bounded scan must cleanly skip control batch and read both JSON rows
          schema = Querious::Columnar::Schema.new([
            Querious::Columnar::Field.new("id", Querious::Columnar::DataType.int64, nullable: false),
          ])
          session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
          session.register_table(
            "ctrl_tbl",
            Querious::Kafka::KafkaSourceTable.new(client: client, topic: "created_topic", schema: schema, bounded: true),
          )
          batches = session.collect(session.sql("SELECT id FROM ctrl_tbl ORDER BY id"))
          ids = [] of Int64
          begin
            batches.each do |b|
              c = b["id"].as(Querious::Columnar::Int64Array)
              b.row_count.times { |i| ids << c[i].not_nil! }
            end
          ensure
            batches.each(&.release)
          end
          ids.should eq([1_i64, 2_i64])
        ensure
          client.close
          broker.close
        end
      end
    end
  end
end
