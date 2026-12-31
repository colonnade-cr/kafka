require "json"
require "../src/queryflow-kafka"

module KafkaBench
  alias RB = QueryFlow::Kafka::Protocol::RecordBatchV2

  struct BenchResult
    include JSON::Serializable

    getter name : String
    getter iterations : Int32
    getter min_ms : Float64
    getter median_ms : Float64
    getter p95_ms : Float64
    getter ops_per_sec : Float64
    getter items_per_sec : Float64
    getter unit : String

    def initialize(
      @name : String,
      @iterations : Int32,
      @min_ms : Float64,
      @median_ms : Float64,
      @p95_ms : Float64,
      @ops_per_sec : Float64,
      @items_per_sec : Float64,
      @unit : String,
    )
    end
  end

  struct BenchReport
    include JSON::Serializable

    getter shard : String
    getter benchmarks : Array(BenchResult)

    def initialize(@shard : String, @benchmarks : Array(BenchResult))
    end
  end

  def self.measure(
    name : String,
    items_per_iter : Int64,
    unit : String,
    warmup : Int32 = 2,
    iterations : Int32 = 10,
    &block : -> Nil
  ) : BenchResult
    warmup.times { block.call }

    times = Array(Float64).new(iterations)
    iterations.times do
      t0 = Time.instant
      block.call
      times << (Time.instant - t0).total_milliseconds
    end

    times.sort!
    min_ms = times.first
    mid = times.size // 2
    median_ms = times.size.odd? ? times[mid] : (times[mid - 1] + times[mid]) / 2.0
    p95_idx = ((times.size * 0.95).ceil.to_i - 1).clamp(0, times.size - 1)
    p95_ms = times[p95_idx]

    ops_per_sec = median_ms > 0.0 ? 1000.0 / median_ms : 0.0
    items_per_sec = items_per_iter.to_f64 * ops_per_sec

    BenchResult.new(
      name: name,
      iterations: iterations,
      min_ms: min_ms.round(3),
      median_ms: median_ms.round(3),
      p95_ms: p95_ms.round(3),
      ops_per_sec: ops_per_sec.round(1),
      items_per_sec: items_per_sec.round(1),
      unit: unit,
    )
  end

  def self.print_table(report : BenchReport) : Nil
    puts "Benchmark: #{report.shard}"
    puts "-" * 96
    printf("%-34s %5s %9s %9s %9s %14s %s\n", "Name", "Iters", "Min(ms)", "Med(ms)", "P95(ms)", "Throughput", "Unit")
    puts "-" * 96
    report.benchmarks.each do |b|
      printf(
        "%-34s %5d %9.3f %9.3f %9.3f %14.1f %s\n",
        b.name, b.iterations, b.min_ms, b.median_ms, b.p95_ms, b.items_per_sec, b.unit
      )
    end
    puts "-" * 96
  end

  def self.run : Nil
    json_mode = ARGV.includes?("--json")
    results = [] of BenchResult

    # Build 50k realistic Kafka records split across 50 batches of 1,000 records
    # (40 uncompressed + 10 gzip-compressed to cover both codecs in RecordBatch v2)
    num_batches = 50
    recs_per_batch = 1_000
    base_ts = 1_700_000_000_000_i64
    regions = ["us-east", "us-west", "eu-west", "ap-south"]
    hdr = [QueryFlow::Kafka::KafkaHeader.new("content-type", "application/json")]

    record_batches = Array(Array(QueryFlow::Kafka::KafkaRecord)).new(num_batches) do |b_idx|
      base = b_idx * recs_per_batch
      Array(QueryFlow::Kafka::KafkaRecord).new(recs_per_batch) do |i|
        id = base + i
        QueryFlow::Kafka::KafkaRecord.new(
          value: %({"id":#{id},"region":"#{regions[id & 3]}","amount":#{(id % 500) * 1.25},"ok":true}),
          key: "k-#{id & 255}",
          headers: hdr,
          timestamp: base_ts + id,
        )
      end
    end

    encoded_batches = Array(Bytes).new(num_batches)
    record_batches.each_with_index do |recs, idx|
      attrs = (idx % 5 == 0) ? RB::COMPRESSION_GZIP : RB::COMPRESSION_NONE
      encoded_batches << RB.encode(recs, base_offset: (idx * recs_per_batch).to_i64, attributes: attrs)
    end

    # 1. Encode 50k Kafka RecordBatch v2 records (uncompressed + gzip)
    sink = 0_i64
    results << measure("kafka_record_batch_v2_encode_50k", 50_000_i64, "recs/s", warmup: 2, iterations: 8) do
      total_bytes = 0_i64
      record_batches.each_with_index do |recs, idx|
        attrs = (idx % 5 == 0) ? RB::COMPRESSION_GZIP : RB::COMPRESSION_NONE
        raw = RB.encode(recs, base_offset: (idx * recs_per_batch).to_i64, attributes: attrs)
        total_bytes += raw.size
      end
      sink += total_bytes
    end

    # 2. Decode 50k Kafka RecordBatch v2 records with CRC32C verification (+ gzip decompression)
    results << measure("kafka_record_batch_v2_decode_50k", 50_000_i64, "recs/s", warmup: 2, iterations: 8) do
      decoded_recs = 0_i64
      encoded_batches.each do |raw|
        batches = RB.decode_all(raw)
        batches.each { |b| decoded_recs += b.records.size }
      end
      raise "Unexpected decoded record count: #{decoded_recs}" unless decoded_recs == 50_000_i64
      sink += decoded_recs
    end

    raise "unreachable" if sink == 0_i64

    report = BenchReport.new("queryflow-kafka", results)
    if json_mode
      puts report.to_json
    else
      print_table(report)
    end
  end
end

KafkaBench.run
