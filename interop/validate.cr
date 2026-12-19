# Standalone live Redpanda (Kafka) interoperability validation suite for `querious-kafka`.
#
# Run from `shards/querious-kafka`:
#   crystal run -Dexecution_context interop/validate.cr
#
# Optional environment overrides:
#   CONTAINER_CLI  - force `docker` or `container` (auto-detected by default)
#   REDPANDA_IMAGE - container image (default: redpandadata/redpanda:v24.3.6)

require "socket"
require "../src/querious-kafka"

REDPANDA_IMAGE = ENV["REDPANDA_IMAGE"]? || "redpandadata/redpanda:v24.3.6"

class ValidationRunner
  getter passed = 0
  getter failed = 0
  getter failures = [] of String

  def section(name : String, &) : Nil
    print "  [RUN ] #{name} ... "
    STDOUT.flush
    t0 = Time.instant
    begin
      yield
      elapsed_ms = (Time.instant - t0).total_milliseconds.round(1)
      @passed += 1
      puts "PASS (#{elapsed_ms}ms)"
    rescue ex
      elapsed_ms = (Time.instant - t0).total_milliseconds.round(1)
      @failed += 1
      msg = "#{name}: #{ex.class}: #{ex.message}"
      @failures << msg
      puts "FAIL (#{elapsed_ms}ms)"
      puts "         #{ex.class}: #{ex.message}"
      if bt = ex.backtrace?
        bt.first(6).each { |line| puts "           #{line}" }
      end
    end
    STDOUT.flush
  end

  def assert(cond : Bool, msg : String) : Nil
    raise "Assertion failed: #{msg}" unless cond
  end

  def assert_eq(actual, expected, msg : String = "") : Nil
    unless actual == expected
      prefix = msg.empty? ? "" : "#{msg}: "
      raise "Assertion failed: #{prefix}expected #{expected.inspect}, got #{actual.inspect}"
    end
  end
end

def run_cmd(cmd : String, args : Array(String)) : {Int32, String, String}
  out_io = IO::Memory.new
  err_io = IO::Memory.new
  status = Process.run(cmd, args, output: out_io, error: err_io)
  {status.exit_code, out_io.to_s, err_io.to_s}
end

def detect_container_cli : String
  if env_cli = ENV["CONTAINER_CLI"]?
    cli = env_cli.strip
    return cli unless cli.empty?
  end
  if Process.find_executable("docker")
    code, _, _ = run_cmd("docker", ["info"])
    return "docker" if code == 0
  end
  if Process.find_executable("container")
    code, _, _ = run_cmd("container", ["ls"])
    return "container" if code == 0
  end
  raise "No container CLI found (tried `docker` and `container`; set CONTAINER_CLI to override)"
end

def find_free_port : Int32
  server = TCPServer.new("127.0.0.1", 0)
  port = server.local_address.port
  server.close
  port
end

def wait_for_kafka_ready(host : String, port : Int32, timeout : Time::Span = 60.seconds) : Nil
  deadline = Time.instant + timeout
  last_err = "not ready"

  while Time.instant < deadline
    begin
      client = Querious::Kafka::Client.new(host, port, client_id: "querious-ready-probe")
      begin
        versions = client.api_versions
        meta = client.metadata(nil)
        if !versions.empty? && !meta.brokers.empty?
          return
        end
        last_err = "empty api_versions or brokers"
      ensure
        client.close rescue nil
      end
    rescue ex
      last_err = "#{ex.class}: #{ex.message}"
    end
    sleep(300.milliseconds)
  end
  raise "Timed out waiting for Kafka broker at #{host}:#{port} (last error: #{last_err})"
end

def with_checked_pool(runner : ValidationRunner, & : Querious::Columnar::MemoryPool ->) : Nil
  pool = Querious::Columnar::MemoryPool.new
  begin
    yield pool
    runner.assert_eq(pool.used_bytes, 0_i64, "MemoryPool leaked bytes")
    runner.assert_eq(pool.live_allocations, 0_i64, "MemoryPool leaked allocations")
  ensure
    pool.trim_cache
  end
end

cli = detect_container_cli
port = find_free_port
kafka_host = "127.0.0.1"
container_name = "querious-kafka-interop-#{Process.pid}-#{Random.rand(100_000)}"
run_id = "#{Time.utc.to_unix_ms}-#{Random.rand(10_000)}"

puts "=== querious-kafka Live Redpanda Interop Validation ==="
puts "Container CLI : #{cli}"
puts "Image         : #{REDPANDA_IMAGE}"
puts "Broker        : #{kafka_host}:#{port}"
STDOUT.flush

run_cmd(cli, ["rm", "-f", container_name])
code, out_s, err_s = run_cmd(
  cli,
  [
    "run", "-d", "--rm",
    "--name", container_name,
    "-p", "127.0.0.1:#{port}:19092",
    REDPANDA_IMAGE,
    "redpanda", "start",
    "--smp", "1",
    "--memory", "512M",
    "--overprovisioned",
    "--kafka-addr", "internal://0.0.0.0:9092,external://0.0.0.0:19092",
    "--advertise-kafka-addr", "internal://127.0.0.1:9092,external://127.0.0.1:#{port}",
  ],
)
unless code == 0
  STDERR.puts "Failed to start Redpanda container via `#{cli}` (exit=#{code}): #{err_s} #{out_s}"
  exit 1
end

runner = ValidationRunner.new

begin
  wait_for_kafka_ready(kafka_host, port, timeout: 60.seconds)

  events_topic = "querious-interop-events-#{run_id}"

  # 1. ApiVersions & CreateTopics + Metadata discovery
  runner.section("1. ApiVersions, CreateTopics & Metadata discovery") do
    client = Querious::Kafka::Client.new(kafka_host, port, client_id: "querious-interop")
    begin
      versions = client.api_versions
      runner.assert(versions.size > 5, "expected multiple API versions, got #{versions.size}")
      keys = versions.map(&.api_key)
      [
        Querious::Kafka::Protocol::PRODUCE,
        Querious::Kafka::Protocol::FETCH,
        Querious::Kafka::Protocol::LIST_OFFSETS,
        Querious::Kafka::Protocol::METADATA,
        Querious::Kafka::Protocol::OFFSET_COMMIT,
        Querious::Kafka::Protocol::OFFSET_FETCH,
        Querious::Kafka::Protocol::FIND_COORDINATOR,
        Querious::Kafka::Protocol::API_VERSIONS,
        Querious::Kafka::Protocol::CREATE_TOPICS,
      ].each do |k|
        runner.assert(keys.includes?(k), "broker missing expected API key #{k}")
      end

      client.create_topic(events_topic, num_partitions: 2, replication_factor: 1_i16)
      client.create_topic(events_topic, num_partitions: 2, replication_factor: 1_i16, ignore_already_exists: true)

      meta = client.metadata([events_topic])
      runner.assert(meta.brokers.size >= 1, "expected >= 1 broker")
      runner.assert_eq(meta.brokers[0].host, kafka_host, "broker advertised host")
      runner.assert_eq(meta.brokers[0].port, port, "broker advertised port")
      runner.assert_eq(meta.topics.size, 1, "requested topic count")
      topic = meta.topics[0]
      runner.assert_eq(topic.name, events_topic, "topic name")
      runner.assert_eq(topic.error_code, 0_i16, "topic error_code")
      runner.assert_eq(topic.partitions.size, 2, "partition count")
    ensure
      client.close
    end
  end

  # 2. Produce 10 keyed JSON/binary records + headers + ListOffsets + Fetch byte-for-byte
  runner.section("2. Produce, ListOffsets & Fetch byte-for-byte (+ headers & mid-batch)") do
    client = Querious::Kafka::Client.new(kafka_host, port, client_id: "querious-interop")
    begin
      partition = 0
      runner.assert_eq(client.list_offset(events_topic, partition, Querious::Kafka::Protocol::EARLIEST_TIMESTAMP), 0_i64, "initial earliest")
      runner.assert_eq(client.list_offset(events_topic, partition, Querious::Kafka::Protocol::LATEST_TIMESTAMP), 0_i64, "initial latest")

      base_ts = Time.utc.to_unix_ms
      records = Array(Querious::Kafka::KafkaRecord).new(10) do |i|
        key_bytes = "key-#{i}".to_slice.dup
        val_bytes = if i.even?
                      %({"idx":#{i},"kind":"json","payload":"hello-#{i}"}).to_slice.dup
                    else
                      Bytes[0x00_u8, 0x01_u8, 0x7F_u8, 0x80_u8, i.to_u8, 0xFE_u8, 0xFF_u8]
                    end
        headers = [
          Querious::Kafka::KafkaHeader.new("x-idx", i.to_s),
          Querious::Kafka::KafkaHeader.new("x-null-hdr", nil),
        ]
        Querious::Kafka::KafkaRecord.new(
          value: val_bytes,
          key: key_bytes,
          headers: headers,
          timestamp: base_ts + i * 10,
        )
      end

      runner.assert_eq(client.produce(events_topic, partition, records[0, 6]), 0_i64, "first batch base_offset")
      runner.assert_eq(client.produce(events_topic, partition, records[6, 4]), 6_i64, "second batch base_offset")
      runner.assert_eq(client.list_offset(events_topic, partition, Querious::Kafka::Protocol::LATEST_TIMESTAMP), 10_i64, "latest offset after produce")

      fetched, hwm = client.fetch_with_watermark(events_topic, partition, 0_i64)
      runner.assert_eq(hwm, 10_i64, "high_watermark")
      runner.assert_eq(fetched.size, 10, "fetched count")

      10.times do |i|
        rec = fetched[i]
        exp = records[i]
        runner.assert_eq(rec.offset, i.to_i64, "rec[#{i}].offset")
        runner.assert_eq(rec.key, exp.key, "rec[#{i}].key")
        runner.assert_eq(rec.value, exp.value, "rec[#{i}].value")
        runner.assert_eq(rec.timestamp, exp.timestamp, "rec[#{i}].timestamp")
        runner.assert_eq(rec.headers.size, 2, "rec[#{i}].headers.size")
        runner.assert_eq(rec.headers[0].value_string, i.to_s, "rec[#{i}].headers[0]")
        runner.assert_eq(rec.headers[1].value, nil, "rec[#{i}].headers[1]")
      end

      mid = client.fetch(events_topic, partition, 3_i64)
      runner.assert_eq(mid.map(&.offset), (3_i64..9_i64).to_a, "mid-batch fetch offsets")

      tail = client.fetch(events_topic, partition, 10_i64, max_wait_ms: 50)
      runner.assert_eq(tail.size, 0, "end-of-log fetch empty")
    ensure
      client.close
    end
  end

  # 3. Consumer group OffsetCommit / OffsetFetch & FindCoordinator
  runner.section("3. Consumer group OffsetCommit / OffsetFetch & FindCoordinator") do
    client = Querious::Kafka::Client.new(kafka_host, port, client_id: "querious-interop")
    begin
      group = "querious-interop-grp-#{run_id}"
      runner.assert_eq(client.fetch_offset(group, events_topic, 0), -1_i64, "initial uncommitted offset")

      client.commit_offset(group, events_topic, 0, 7_i64, metadata: "checkpoint-7")
      runner.assert_eq(client.fetch_offset(group, events_topic, 0), 7_i64, "committed offset round-trip")

      coord = client.find_coordinator(group)
      runner.assert_eq(coord.error_code, 0_i16, "FindCoordinator error_code")
      runner.assert_eq(coord.host, kafka_host, "FindCoordinator host")
      runner.assert_eq(coord.port, port, "FindCoordinator port")
    ensure
      client.close
    end
  end

  # 4. Gzip RecordBatch v2 + acks=-1 & acks=0 Produce & Fetch
  runner.section("4. Gzip RecordBatch v2 & acks=-1/acks=0 Produce & Fetch") do
    client = Querious::Kafka::Client.new(kafka_host, port, client_id: "querious-interop")
    begin
      gzip_topic = "querious-interop-gzip-#{run_id}"
      client.create_topic(gzip_topic, num_partitions: 1)

      big_val = "querious-gzip-record-" * 40
      gzip_records = [
        Querious::Kafka::KafkaRecord.new(
          value: big_val + "-0",
          key: "gk-0",
          headers: [Querious::Kafka::KafkaHeader.new("x-codec", "gzip")],
        ),
        Querious::Kafka::KafkaRecord.new(value: big_val + "-1", key: "gk-1"),
      ]
      base = client.produce(
        gzip_topic,
        0,
        gzip_records,
        acks: -1_i16,
        compression: Querious::Kafka::Protocol::RecordBatchV2::COMPRESSION_GZIP,
      )
      runner.assert_eq(base, 0_i64, "gzip produce base_offset")

      acks0_ret = client.produce(
        gzip_topic,
        0,
        [Querious::Kafka::KafkaRecord.new(value: "acks0-msg", key: "k-acks0")],
        acks: 0_i16,
      )
      runner.assert_eq(acks0_ret, -1_i64, "acks=0 return value")

      fetched = [] of Querious::Kafka::FetchedRecord
      20.times do
        fetched = client.fetch(gzip_topic, 0, 0_i64, max_wait_ms: 50)
        break if fetched.size >= 3
        sleep(25.milliseconds)
      end
      runner.assert_eq(fetched.size, 3, "fetched gzip + acks=0 count")
      runner.assert_eq(fetched[0].value_string, big_val + "-0", "gzip rec[0].value")
      runner.assert_eq(fetched[0].headers[0].value_string, "gzip", "gzip rec[0].header")
      runner.assert_eq(fetched[2].value_string, "acks0-msg", "acks=0 rec[2].value")
    ensure
      client.close
    end
  end

  # 5. KafkaSink + KafkaSourceTable SQL GROUP BY, group_id resume, multi-partition, live LIMIT & Debezium CDC
  runner.section("5. KafkaSink -> KafkaSourceTable SQL GROUP BY, resume, multi-partition, live LIMIT & CDC") do
    with_checked_pool(runner) do |pool|
      client = Querious::Kafka::Client.new(kafka_host, port, client_id: "querious-interop")
      begin
        sales_topic = "querious-interop-sales-#{run_id}"
        multi_topic = "querious-interop-multi-#{run_id}"
        live_topic = "querious-interop-live-#{run_id}"
        cdc_topic = "querious-interop-cdc-#{run_id}"

        client.create_topic(sales_topic, num_partitions: 1)
        client.create_topic(multi_topic, num_partitions: 2)
        client.create_topic(live_topic, num_partitions: 1)
        client.create_topic(cdc_topic, num_partitions: 1)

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

          sink_stream = session.execute_stream(
            session.sql("SELECT id, region, amount FROM raw_sales WHERE amount >= 10.0 ORDER BY id")
          )
          written = Querious::Kafka::KafkaSink.write_stream(
            sink_stream,
            client,
            sales_topic,
            partition: 0,
            max_batch_records: 2,
            key_column: "region",
          )
          runner.assert_eq(written, 3_i64, "KafkaSink written count")

          grp = "querious-sql-grp-#{run_id}"
          kafka_tbl = Querious::Kafka::KafkaSourceTable.new(
            host: kafka_host,
            port: port,
            topic: sales_topic,
            schema: schema,
            bounded: true,
            group_id: grp,
          )
          session.register_table("kafka_sales", kafka_tbl)

          batches = session.collect(session.sql("SELECT region, SUM(amount) AS total FROM kafka_sales GROUP BY region ORDER BY region"))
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
          runner.assert_eq(regions, ["east", "west"], "SQL GROUP BY regions")
          runner.assert_eq(totals, [30.0, 25.0], "SQL GROUP BY totals")

          # Verify committed offset and resume reading only new record
          runner.assert_eq(client.fetch_offset(grp, sales_topic, 0), 3_i64, "auto-committed offset")
          client.produce(sales_topic, 0, [
            Querious::Kafka::KafkaRecord.new(value: %({"id":5,"region":"south","amount":99.0})),
          ])

          resumed_tbl = Querious::Kafka::KafkaSourceTable.new(
            client: client,
            topic: sales_topic,
            schema: schema,
            bounded: true,
            group_id: grp,
          )
          session.register_table("kafka_sales_resumed", resumed_tbl)
          r_batches = session.collect(session.sql("SELECT id FROM kafka_sales_resumed"))
          r_ids = [] of Int64
          begin
            r_batches.each do |b|
              id_c = b["id"].as(Querious::Columnar::Int64Array)
              b.row_count.times { |i| r_ids << id_c[i].not_nil! }
            end
          ensure
            r_batches.each(&.release)
          end
          runner.assert_eq(r_ids, [5_i64], "resumed consumer group read only new record")
          runner.assert_eq(client.fetch_offset(grp, sales_topic, 0), 4_i64, "auto-committed offset after resume")

          # Multi-partition bounded scan
          tick_schema = Querious::Columnar::Schema.new([
            Querious::Columnar::Field.new("seq", Querious::Columnar::DataType.int64, nullable: false),
            Querious::Columnar::Field.new("val", Querious::Columnar::DataType.int64, nullable: false),
          ])
          client.produce(multi_topic, 0, [
            Querious::Kafka::KafkaRecord.new(value: %({"seq":1,"val":10})),
            Querious::Kafka::KafkaRecord.new(value: %({"seq":3,"val":30})),
          ])
          client.produce(multi_topic, 1, [
            Querious::Kafka::KafkaRecord.new(value: %({"seq":2,"val":20})),
            Querious::Kafka::KafkaRecord.new(value: %({"seq":4,"val":40})),
          ])
          session.register_table(
            "redpanda_multi",
            Querious::Kafka::KafkaSourceTable.new(
              host: kafka_host,
              port: port,
              topic: multi_topic,
              schema: tick_schema,
              partitions: [0, 1],
              bounded: true,
            ),
          )
          mbatches = session.collect(session.sql("SELECT SUM(val) AS total FROM redpanda_multi"))
          begin
            runner.assert_eq(mbatches[0]["total"].as(Querious::Columnar::Int64Array)[0], 100_i64, "multi-partition SUM")
          ensure
            mbatches.each(&.release)
          end

          # Unbounded live tail with async producer + SQL LIMIT cancellation
          session.register_table(
            "redpanda_live",
            Querious::Kafka::KafkaSourceTable.new(
              host: kafka_host,
              port: port,
              topic: live_topic,
              schema: tick_schema,
              bounded: false,
              poll_interval: 10.milliseconds,
            ),
          )
          live_pub = Querious::Kafka::Client.new(kafka_host, port, client_id: "querious-live-pub")
          spawn do
            begin
              1_i64.upto(8_i64) do |i|
                sleep(10.milliseconds)
                break if live_pub.closed?
                live_pub.produce(live_topic, 0, [
                  Querious::Kafka::KafkaRecord.new(value: %({"seq":#{i},"val":#{i * 10}})),
                ]) rescue break
              end
            ensure
              live_pub.close rescue nil
            end
          end
          lbatches = session.collect(session.sql("SELECT seq FROM redpanda_live LIMIT 4"))
          lseqs = [] of Int64
          begin
            lbatches.each do |b|
              sc = b["seq"].as(Querious::Columnar::Int64Array)
              b.row_count.times { |i| lseqs << sc[i].not_nil! }
            end
          ensure
            lbatches.each(&.release)
          end
          runner.assert_eq(lseqs, [1_i64, 2_i64, 3_i64, 4_i64], "live unbounded Kafka tail LIMIT 4")

          # Debezium CDC -> SQL EMIT CHANGES -> MaterializedView
          cdc_events = [
            %({"op":"r","before":null,"after":{"id":1,"region":"east","amount":10.0},"ts_ms":1000}),
            %({"op":"c","before":null,"after":{"id":2,"region":"west","amount":50.0},"ts_ms":1001}),
            %({"op":"u","before":{"id":1,"region":"east","amount":10.0},"after":{"id":1,"region":"east","amount":40.0},"ts_ms":1002}),
            %({"op":"d","before":{"id":2,"region":"west","amount":50.0},"after":null,"ts_ms":1003}),
          ]
          client.produce(cdc_topic, 0, cdc_events.map { |j| Querious::Kafka::KafkaRecord.new(value: j) })

          cdc_tbl = Querious::Kafka::KafkaSourceTable.new(
            host: kafka_host,
            port: port,
            topic: cdc_topic,
            schema: schema,
            format: Querious::Connectors::PayloadFormat::DebeziumCdc,
            bounded: true,
          )
          session.register_table("redpanda_cdc", cdc_tbl)
          cdc_stream = session.execute_stream(
            session.sql("SELECT region, SUM(amount) AS total, COUNT(*) AS cnt FROM redpanda_cdc GROUP BY region EMIT CHANGES")
          )
          mv = Querious::MaterializedView.new(cdc_stream.schema)
          mv.consume(cdc_stream)
          runner.assert_eq(mv.rows, [{"region" => "east", "total" => 40.0, "cnt" => 1_i64}], "Redpanda CDC MaterializedView")
        ensure
          raw_table.release
        end
      ensure
        client.close
      end
    end
  end
ensure
  run_cmd(cli, ["rm", "-f", container_name])
end

puts "=== Summary: #{runner.passed} passed, #{runner.failed} failed ==="
unless runner.failures.empty?
  runner.failures.each { |f| puts "  FAIL: #{f}" }
end
exit(runner.failed == 0 ? 0 : 1)
