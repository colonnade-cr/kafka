require "sync"
require "querious-connectors"
require "./client"

module Querious
  module Kafka
    # Streaming or bounded `TableProvider` reading from one or more Kafka / Redpanda
    # topic partitions using the pure-Crystal `Querious::Kafka::Client`.
    #
    # Supports both plain JSON (`Connectors::PayloadFormat::Json`) and Debezium CDC
    # (`Connectors::PayloadFormat::DebeziumCdc`, emitting `ChangelogOp` batches directly
    # into SQL `EMIT CHANGES` queries and `Querious::MaterializedView`), plus optional
    # consumer-group offset tracking and commits.
    #
    # ```
    # source = Querious::Kafka::KafkaSourceTable.new(
    #   host: "127.0.0.1",
    #   port: 9092,
    #   topic: "events",
    #   schema: schema,
    #   partitions: [0, 1],
    #   group_id: "analytics-cg",
    # )
    # session.register_table("events", source)
    # ```
    class KafkaSourceTable
      include TableProvider

      getter host : String
      getter port : Int32
      getter client : Client?
      getter topic : String
      getter schema : Arrow::Schema
      getter partitions : Array(Int32)
      getter format : Connectors::PayloadFormat
      getter start_offset : Int64?
      getter end_offset : Int64?
      getter? bounded : Bool
      getter group_id : String?
      getter? auto_commit : Bool
      getter max_bytes : Int32
      getter fetch_max_wait_ms : Int32
      getter poll_interval : Time::Span
      getter client_id : String

      # Creates a `KafkaSourceTable` that opens dedicated broker connection(s) per scan.
      def initialize(
        @host : String,
        @port : Int32,
        @topic : String,
        @schema : Arrow::Schema,
        partitions : Array(Int32) = [0],
        partition : Int32? = nil,
        @format : Connectors::PayloadFormat = Connectors::PayloadFormat::Json,
        @start_offset : Int64? = nil,
        @end_offset : Int64? = nil,
        @bounded : Bool = false,
        @group_id : String? = nil,
        @auto_commit : Bool = true,
        @max_bytes : Int32 = 1_048_576_i32,
        @fetch_max_wait_ms : Int32 = 50_i32,
        @poll_interval : Time::Span = 10.milliseconds,
        @client_id : String = "querious-kafka",
      )
        @client = nil
        @partitions = partition ? [partition] : partitions
        raise ArgumentError.new("partitions cannot be empty") if @partitions.empty?
      end

      # Creates a `KafkaSourceTable` backed by an existing thread-safe `Kafka::Client`.
      def initialize(
        client : Client,
        @topic : String,
        @schema : Arrow::Schema,
        partitions : Array(Int32) = [0],
        partition : Int32? = nil,
        @format : Connectors::PayloadFormat = Connectors::PayloadFormat::Json,
        @start_offset : Int64? = nil,
        @end_offset : Int64? = nil,
        @bounded : Bool = false,
        @group_id : String? = nil,
        @auto_commit : Bool = true,
        @max_bytes : Int32 = 1_048_576_i32,
        @fetch_max_wait_ms : Int32 = 50_i32,
        @poll_interval : Time::Span = 10.milliseconds,
      )
        @client = client
        @host = client.host
        @port = client.port
        @client_id = client.client_id
        @partitions = partition ? [partition] : partitions
        raise ArgumentError.new("partitions cannot be empty") if @partitions.empty?
      end

      def boundedness : Boundedness
        (@bounded || !@end_offset.nil?) ? Boundedness::Bounded : Boundedness::Unbounded
      end

      def scan(
        projection : Array(Int32)?,
        filters : Array(LogicalExpr),
        fetch : Int64?,
      ) : ExecutionPlan
        KafkaScanExec.new(
          host: @host,
          port: @port,
          client: @client,
          topic: @topic,
          full_schema: @schema,
          partitions: @partitions,
          format: @format,
          start_offset: @start_offset,
          end_offset: @end_offset,
          bounded: @bounded,
          group_id: @group_id,
          auto_commit: @auto_commit,
          max_bytes: @max_bytes,
          fetch_max_wait_ms: @fetch_max_wait_ms,
          poll_interval: @poll_interval,
          client_id: @client_id,
          projection: projection,
          fetch: fetch,
        )
      end
    end

    # Physical scan operator for `KafkaSourceTable`.
    class KafkaScanExec < ExecutionPlan
      getter host : String
      getter port : Int32
      getter client : Client?
      getter topic : String
      getter full_schema : Arrow::Schema
      getter schema : Arrow::Schema
      getter partitions : Array(Int32)
      getter format : Connectors::PayloadFormat
      getter start_offset : Int64?
      getter end_offset : Int64?
      getter? bounded : Bool
      getter group_id : String?
      getter? auto_commit : Bool
      getter max_bytes : Int32
      getter fetch_max_wait_ms : Int32
      getter poll_interval : Time::Span
      getter client_id : String
      getter projection : Array(Int32)?
      getter fetch : Int64?

      def initialize(
        @host : String,
        @port : Int32,
        @client : Client?,
        @topic : String,
        @full_schema : Arrow::Schema,
        @partitions : Array(Int32) = [0],
        @format : Connectors::PayloadFormat = Connectors::PayloadFormat::Json,
        @start_offset : Int64? = nil,
        @end_offset : Int64? = nil,
        @bounded : Bool = false,
        @group_id : String? = nil,
        @auto_commit : Bool = true,
        @max_bytes : Int32 = 1_048_576_i32,
        @fetch_max_wait_ms : Int32 = 50_i32,
        @poll_interval : Time::Span = 10.milliseconds,
        @client_id : String = "querious-kafka",
        @projection : Array(Int32)? = nil,
        @fetch : Int64? = nil,
      )
        @schema = if proj = @projection
                    @full_schema.project(proj)
                  else
                    @full_schema
                  end
      end

      def output_partitioning : Partitioning
        Partitioning::Unknown.new(@partitions.size)
      end

      def boundedness : Boundedness
        (@bounded || !@end_offset.nil? || !@fetch.nil?) ? Boundedness::Bounded : Boundedness::Unbounded
      end

      def children : Array(ExecutionPlan)
        [] of ExecutionPlan
      end

      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        unless partition >= 0 && partition < @partitions.size
          raise ArgumentError.new("KafkaScanExec has #{@partitions.size} partition(s), got #{partition}")
        end

        kafka_partition = @partitions[partition]
        KafkaPartitionStream.new(
          host: @host,
          port: @port,
          shared_client: @client,
          topic: @topic,
          kafka_partition: kafka_partition,
          schema: @schema,
          format: @format,
          start_offset: @start_offset,
          end_offset: @end_offset,
          bounded: @bounded,
          group_id: @group_id,
          auto_commit: @auto_commit,
          max_bytes: @max_bytes,
          fetch_max_wait_ms: @fetch_max_wait_ms,
          poll_interval: @poll_interval,
          client_id: @client_id,
          fetch: @fetch,
          context: context,
        )
      end

      def describe(io : IO, indent : Int32 = 0) : Nil
        mode = boundedness.bounded? ? "bounded" : "unbounded"
        parts = [
          "KafkaScanExec: #{@topic.inspect} partitions=#{@partitions.inspect} mode=#{mode} format=#{@format}",
        ]
        if gid = @group_id
          parts << "group_id=#{gid.inspect}"
        end
        if proj = @projection
          parts << "projection=[#{proj.map { |i| @full_schema[i].name }.join(", ")}]"
        end
        if f = @fetch
          parts << "fetch=#{f}"
        end
        write_line(io, indent, parts.join(' '))
      end

      private class KafkaPartitionStream < RecordBatchStream
        getter schema : Arrow::Schema

        @channel : Channel(StreamMessage)
        @cancellation : CancellationToken
        @closed = Atomic(Bool).new(false)
        @stop_ch = Channel(Nil).new(1)
        @done = Channel(Nil).new(1)
        @transport_mutex = Sync::Mutex.new
        @owned_client : Client? = nil

        def initialize(
          host : String,
          port : Int32,
          shared_client : Client?,
          topic : String,
          kafka_partition : Int32,
          @schema : Arrow::Schema,
          format : Connectors::PayloadFormat,
          start_offset : Int64?,
          end_offset : Int64?,
          bounded : Bool,
          group_id : String?,
          auto_commit : Bool,
          max_bytes : Int32,
          fetch_max_wait_ms : Int32,
          poll_interval : Time::Span,
          client_id : String,
          fetch : Int64?,
          context : TaskContext,
        )
          @channel = Channel(StreamMessage).new(context.channel_capacity)
          @cancellation = context.cancellation
          sender = StreamSender.new(@channel, @cancellation)
          pool = context.memory_pool

          context.execution_context.spawn do
            run_producer(
              host: host,
              port: port,
              shared_client: shared_client,
              topic: topic,
              kafka_partition: kafka_partition,
              format: format,
              start_offset: start_offset,
              end_offset: end_offset,
              bounded: bounded,
              group_id: group_id,
              auto_commit: auto_commit,
              max_bytes: max_bytes,
              fetch_max_wait_ms: fetch_max_wait_ms,
              poll_interval: poll_interval,
              client_id: client_id,
              fetch: fetch,
              sender: sender,
              pool: pool,
            )
          end
        end

        def next_message : StreamMessage
          return EndOfStream.new if @closed.get

          msg = @channel.receive?
          return EndOfStream.new if msg.nil?

          if msg.is_a?(StreamError)
            close
            raise msg.exception
          end

          if msg.is_a?(EndOfStream)
            @closed.set(true)
          end

          msg
        end

        def close : Nil
          return if @closed.swap(true)

          @cancellation.cancel
          @stop_ch.close
          close_owned_client
          @channel.close
          drain_channel

          # Wait for the background poll fiber to finish so no pool allocations
          # can race after `#close` returns.
          select
          when @done.receive?
          when timeout(2.seconds)
          end
          drain_channel
        end

        private def close_owned_client : Nil
          @transport_mutex.synchronize do
            @owned_client.try do |c|
              c.close rescue nil
            end
            @owned_client = nil
          end
        end

        private def drain_channel : Nil
          while (queued = @channel.receive?)
            queued.release if queued.is_a?(Arrow::RecordBatch)
          end
        end

        private def sleep_interruptible(span : Time::Span) : Bool
          return false if @closed.get || @cancellation.cancelled?
          select
          when @stop_ch.receive?
            false
          when timeout(span)
            !(@closed.get || @cancellation.cancelled?)
          end
        end

        private def resolve_start_offset(
          client : Client,
          topic : String,
          partition : Int32,
          start_offset : Int64?,
          group_id : String?,
        ) : Int64
          if so = start_offset
            if so == Protocol::EARLIEST_TIMESTAMP || so == Protocol::LATEST_TIMESTAMP
              return client.list_offset(topic, partition, so)
            end
            return so
          end

          if gid = group_id
            committed = client.fetch_offset(gid, topic, partition)
            return committed if committed >= 0_i64
          end

          client.list_offset(topic, partition, Protocol::EARLIEST_TIMESTAMP)
        end

        private def run_producer(
          host : String,
          port : Int32,
          shared_client : Client?,
          topic : String,
          kafka_partition : Int32,
          format : Connectors::PayloadFormat,
          start_offset : Int64?,
          end_offset : Int64?,
          bounded : Bool,
          group_id : String?,
          auto_commit : Bool,
          max_bytes : Int32,
          fetch_max_wait_ms : Int32,
          poll_interval : Time::Span,
          client_id : String,
          fetch : Int64?,
          sender : StreamSender,
          pool : Arrow::MemoryPool,
        ) : Nil
          client = if shared = shared_client
                     shared
                   else
                     c = Client.new(host, port, client_id: client_id)
                     registered = @transport_mutex.synchronize do
                       if @closed.get || @cancellation.cancelled?
                         c.close rescue nil
                         false
                       else
                         @owned_client = c
                         true
                       end
                     end
                     return unless registered
                     c
                   end

          current_offset = resolve_start_offset(client, topic, kafka_partition, start_offset, group_id)
          stop_offset : Int64? = if eo = end_offset
            eo
          elsif bounded
            client.list_offset(topic, kafka_partition, Protocol::LATEST_TIMESTAMP)
          else
            nil
          end

          emitted = 0_i64
          last_committed = -1_i64
          is_bounded_run = !stop_offset.nil?

          loop do
            break if @closed.get || sender.cancelled?
            break if fetch && emitted >= fetch
            break if stop_offset && current_offset >= stop_offset

            records, _hwm, next_offset = client.fetch_partition_batch(
              topic,
              kafka_partition,
              current_offset,
              max_bytes: max_bytes,
              max_wait_ms: is_bounded_run ? 10_i32 : fetch_max_wait_ms,
              min_bytes: 1_i32,
            )

            break if @closed.get || sender.cancelled?

            if records.empty?
              if next_offset > current_offset
                # Advance past control batches (e.g. transaction commit/abort markers)
                current_offset = stop_offset ? Math.min(next_offset, stop_offset) : next_offset
                break if stop_offset && current_offset >= stop_offset
                next
              end
              break if stop_offset && current_offset >= stop_offset
              break unless sleep_interruptible(poll_interval)
              next
            end

            stopped_early = false
            records.each do |rec|
              break if @closed.get || sender.cancelled?
              if stop_offset && rec.offset >= stop_offset
                current_offset = stop_offset
                stopped_early = true
                break
              end

              current_offset = rec.offset + 1_i64

              val = rec.value
              next if val.nil? || val.empty?

              batch = Connectors::PayloadDecoder.decode(String.new(val), @schema, format, pool)
              if batch.empty?
                batch.release
                next
              end

              if fetch
                remaining = (fetch - emitted).to_i32
                if remaining <= 0
                  batch.release
                  stopped_early = true
                  break
                end
                if batch.row_count > remaining
                  sliced = batch.slice(0, remaining)
                  batch.release
                  batch = sliced
                end
              end

              emitted += batch.row_count
              unless sender.send(batch)
                stopped_early = true
                break
              end

              if fetch && emitted >= fetch
                stopped_early = true
                break
              end
            end

            if group_id && auto_commit && current_offset > last_committed && !@closed.get
              client.commit_offset(group_id, topic, kafka_partition, current_offset)
              last_committed = current_offset
            end

            break if stopped_early
            break if stop_offset && current_offset >= stop_offset
          end

          if is_bounded_run && !@closed.get && !sender.cancelled?
            sender.send(Watermark::MAX)
          end

          begin
            @channel.send(EndOfStream.new) unless @closed.get || @cancellation.cancelled?
          rescue Channel::ClosedError
          end
        rescue ex : IO::Error | Socket::Error
          unless @closed.get || @cancellation.cancelled?
            begin
              @channel.send(StreamError.new(ex))
            rescue Channel::ClosedError
            end
          end
        rescue ex
          unless @closed.get || @cancellation.cancelled?
            begin
              @channel.send(StreamError.new(ex))
            rescue Channel::ClosedError
            end
          end
        ensure
          close_owned_client
          @channel.close
          begin
            @done.send(nil)
          rescue Channel::ClosedError
          end
        end
      end
    end

    # Consumes any `RecordBatchStream`, serializes each row to JSON via
    # `Connectors::NdjsonCodec.row_to_json`, produces Kafka RecordBatch v2 batches
    # to `(topic, partition)`, and deterministically releases every `RecordBatch`.
    #
    # ```
    # client = Querious::Kafka::Client.new("127.0.0.1", 9092)
    # sink = Querious::Kafka::KafkaSink.new(client, "orders-out", key_column: "order_id")
    # written = sink.write_stream(session.execute_stream(session.sql("SELECT order_id, amount FROM orders")))
    # ```
    class KafkaSink
      getter client : Client
      getter topic : String
      getter partition : Int32
      getter max_batch_records : Int32
      getter key_column : String?

      def initialize(
        @client : Client,
        @topic : String,
        @partition : Int32 = 0,
        @max_batch_records : Int32 = 1_024,
        @key_column : String? = nil,
      )
        raise ArgumentError.new("max_batch_records must be >= 1") if @max_batch_records < 1
      end

      # Drains `stream`, producing JSON-encoded records to `#topic` and returning
      # the total number of rows written. Every consumed `RecordBatch` is released.
      def write_stream(stream : RecordBatchStream) : Int64
        written = 0_i64
        key_col_idx : Int32? = nil
        if kc = @key_column
          key_col_idx = stream.schema.index_of?(kc)
          raise SchemaError.new("KafkaSink key_column #{kc.inspect} not found in schema") unless key_col_idx
        end

        buffer = Array(KafkaRecord).new(Math.min(@max_batch_records, 256))

        stream.each_batch do |batch|
          begin
            next if batch.empty?
            now_ms = Time.utc.to_unix_ms

            if sel = batch.selection
              sel_ptr = sel.indices_ptr
              sel.length.times do |k|
                r = sel_ptr[k].to_i32
                buffer << build_record(batch, r, key_col_idx, now_ms)
                if buffer.size >= @max_batch_records
                  @client.produce(@topic, @partition, buffer)
                  written += buffer.size
                  buffer.clear
                end
              end
            else
              batch.physical_row_count.times do |r|
                buffer << build_record(batch, r, key_col_idx, now_ms)
                if buffer.size >= @max_batch_records
                  @client.produce(@topic, @partition, buffer)
                  written += buffer.size
                  buffer.clear
                end
              end
            end

            unless buffer.empty?
              @client.produce(@topic, @partition, buffer)
              written += buffer.size
              buffer.clear
            end
          ensure
            batch.release
          end
        end

        written
      end

      # Convenience class-level wrapper constructing a `KafkaSink` and invoking `#write_stream`.
      def self.write_stream(
        stream : RecordBatchStream,
        client : Client,
        topic : String,
        partition : Int32 = 0,
        max_batch_records : Int32 = 1_024,
        key_column : String? = nil,
      ) : Int64
        new(
          client,
          topic,
          partition: partition,
          max_batch_records: max_batch_records,
          key_column: key_column,
        ).write_stream(stream)
      end

      private def build_record(
        batch : Arrow::RecordBatch,
        row : Int32,
        key_col_idx : Int32?,
        timestamp_ms : Int64,
      ) : KafkaRecord
        json = Connectors::NdjsonCodec.row_to_json(batch, row)
        key_bytes = key_col_idx ? extract_key_bytes(batch[key_col_idx], row) : nil
        KafkaRecord.new(value: json.to_slice.dup, key: key_bytes, timestamp: timestamp_ms)
      end

      private def extract_key_bytes(col : Arrow::ColumnArray, row : Int32) : Bytes?
        return nil if col.null?(row)
        case col
        when Arrow::Utf8ViewArray then col.raw_bytes(row).dup
        when Arrow::Int8Array     then col.raw_value(row).to_s.to_slice.dup
        when Arrow::Int16Array    then col.raw_value(row).to_s.to_slice.dup
        when Arrow::Int32Array    then col.raw_value(row).to_s.to_slice.dup
        when Arrow::Int64Array    then col.raw_value(row).to_s.to_slice.dup
        when Arrow::UInt8Array    then col.raw_value(row).to_s.to_slice.dup
        when Arrow::UInt16Array   then col.raw_value(row).to_s.to_slice.dup
        when Arrow::UInt32Array   then col.raw_value(row).to_s.to_slice.dup
        when Arrow::UInt64Array   then col.raw_value(row).to_s.to_slice.dup
        when Arrow::Float32Array  then col.raw_value(row).to_s.to_slice.dup
        when Arrow::Float64Array  then col.raw_value(row).to_s.to_slice.dup
        when Arrow::BooleanArray  then col.raw_value(row).to_s.to_slice.dup
        else
          nil
        end
      end
    end
  end
end
