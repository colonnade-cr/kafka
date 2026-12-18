require "compress/gzip"
require "querious-connectors"

module Querious
  module Kafka
    # Base exception for Kafka broker and client errors.
    class KafkaError < Querious::Error
      getter error_code : Int16

      def initialize(message : String, @error_code : Int16 = -1_i16)
        super(message)
      end
    end

    # Raised when wire-protocol framing or binary decoding fails.
    class ProtocolError < KafkaError
    end

    # Raised when a Kafka RecordBatch v2 fails CRC32C integrity verification.
    class CorruptBatchError < ProtocolError
    end

    # Key/value header attached to a Kafka RecordBatch v2 record.
    struct KafkaHeader
      getter key : String
      getter value : Bytes?

      def initialize(@key : String, @value : Bytes? = nil)
      end

      def initialize(@key : String, value : String)
        @value = value.to_slice.dup
      end

      def value_string : String?
        @value.try { |v| String.new(v) }
      end
    end

    # Record to be produced to a Kafka topic partition.
    struct KafkaRecord
      getter value : Bytes?
      getter key : Bytes?
      getter headers : Array(KafkaHeader)
      getter timestamp : Int64

      def initialize(
        @value : Bytes? = nil,
        @key : Bytes? = nil,
        @headers : Array(KafkaHeader) = [] of KafkaHeader,
        @timestamp : Int64 = Time.utc.to_unix_ms,
      )
      end

      def initialize(
        value : String,
        key : String? = nil,
        @headers : Array(KafkaHeader) = [] of KafkaHeader,
        @timestamp : Int64 = Time.utc.to_unix_ms,
      )
        @value = value.to_slice.dup
        @key = key.try(&.to_slice.dup)
      end

      def value_string : String?
        @value.try { |v| String.new(v) }
      end

      def key_string : String?
        @key.try { |k| String.new(k) }
      end
    end

    # Record fetched from a Kafka topic partition.
    struct FetchedRecord
      getter topic : String
      getter partition : Int32
      getter offset : Int64
      getter timestamp : Int64
      getter key : Bytes?
      getter value : Bytes?
      getter headers : Array(KafkaHeader)

      def initialize(
        @topic : String,
        @partition : Int32,
        @offset : Int64,
        @timestamp : Int64,
        @key : Bytes? = nil,
        @value : Bytes? = nil,
        @headers : Array(KafkaHeader) = [] of KafkaHeader,
      )
      end

      def value_string : String?
        @value.try { |v| String.new(v) }
      end

      def key_string : String?
        @key.try { |k| String.new(k) }
      end
    end

    # Pure-Crystal Apache Kafka / Redpanda binary wire protocol codec.
    module Protocol
      # Kafka Protocol API Keys
      PRODUCE          =  0_i16
      FETCH            =  1_i16
      LIST_OFFSETS     =  2_i16
      METADATA         =  3_i16
      OFFSET_COMMIT    =  8_i16
      OFFSET_FETCH     =  9_i16
      FIND_COORDINATOR = 10_i16
      API_VERSIONS     = 18_i16
      CREATE_TOPICS    = 19_i16

      # Default wire versions implemented by this codec
      PRODUCE_VERSION          = 3_i16
      FETCH_VERSION            = 4_i16
      LIST_OFFSETS_VERSION     = 1_i16
      METADATA_VERSION         = 1_i16
      OFFSET_COMMIT_VERSION    = 2_i16
      OFFSET_FETCH_VERSION     = 1_i16
      FIND_COORDINATOR_VERSION = 0_i16
      API_VERSIONS_VERSION     = 0_i16
      CREATE_TOPICS_VERSION    = 0_i16

      # Well-known ListOffsets special timestamps
      EARLIEST_TIMESTAMP = -2_i64
      LATEST_TIMESTAMP   = -1_i64

      # Well-known Kafka error codes
      ERR_NONE                         =  0_i16
      ERR_OFFSET_OUT_OF_RANGE          =  1_i16
      ERR_CORRUPT_MESSAGE              =  2_i16
      ERR_UNKNOWN_TOPIC_OR_PARTITION   =  3_i16
      ERR_INVALID_MESSAGE_SIZE         =  4_i16
      ERR_LEADER_NOT_AVAILABLE         =  5_i16
      ERR_NOT_LEADER_OR_FOLLOWER       =  6_i16
      ERR_COORDINATOR_LOAD_IN_PROGRESS = 14_i16
      ERR_COORDINATOR_NOT_AVAILABLE    = 15_i16
      ERR_NOT_COORDINATOR              = 16_i16
      ERR_TOPIC_ALREADY_EXISTS         = 36_i16
      ERR_UNKNOWN_SERVER_ERROR         = -1_i16

      MAX_FRAME_SIZE = 256 * 1024 * 1024

      # Pure-Crystal CRC32C (Castagnoli polynomial 0x82F63B78) using ARM64 hardware
      # CRC32C instructions where available and heap-backed slicing-by-8 elsewhere.
      module Crc32c
        extend self

        POLY = 0x82F63B78_u32

        # Heap-backed flat 8x256 lookup table (Slice avoids StaticArray stack-copy on every call).
        TABLES = begin
          flat = Slice(UInt32).new(2048, 0_u32)
          256.times do |i|
            crc = i.to_u32
            8.times do
              crc = (crc & 1_u32) != 0 ? (crc >> 1) ^ POLY : (crc >> 1)
            end
            flat[i] = crc
          end
          (1...8).each do |t|
            prev_base = (t - 1) * 256
            cur_base = t * 256
            256.times do |i|
              prev = flat[prev_base + i]
              flat[cur_base + i] = (prev >> 8) ^ flat[prev & 0xFF_u32]
            end
          end
          flat
        end

        TABLE = TABLES[0, 256]

        def checksum(bytes : Bytes, initial : UInt32 = 0_u32) : UInt32
          crc = ~initial
          ptr = bytes.to_unsafe
          len = bytes.size
          i = 0

          base = TABLES.to_unsafe
          t0 = base
          t1 = base + 256
          t2 = base + 512
          t3 = base + 768
          t4 = base + 1024
          t5 = base + 1280
          t6 = base + 1536
          t7 = base + 1792

          while i + 8 <= len
            lo = 0_u32
            hi = 0_u32
            Intrinsics.memcpy(pointerof(lo).as(Void*), (ptr + i).as(Void*), 4_u64, false)
            Intrinsics.memcpy(pointerof(hi).as(Void*), (ptr + i + 4).as(Void*), 4_u64, false)
            crc ^= lo
            crc = t7[crc & 0xFF_u32] ^
                  t6[(crc >> 8) & 0xFF_u32] ^
                  t5[(crc >> 16) & 0xFF_u32] ^
                  t4[crc >> 24] ^
                  t3[hi & 0xFF_u32] ^
                  t2[(hi >> 8) & 0xFF_u32] ^
                  t1[(hi >> 16) & 0xFF_u32] ^
                  t0[hi >> 24]
            i += 8
          end

          while i < len
            crc = t0[(crc ^ ptr[i].to_u32) & 0xFF_u32] ^ (crc >> 8)
            i += 1
          end

          ~crc
        end
      end

      # Big-endian primitive and ZigZag varint/varlong binary wire helpers.
      module Wire
        extend self

        def write_i8(io : IO, value : Int8) : Nil
          io.write_byte(value.to_u8!)
        end

        def read_i8(io : IO) : Int8
          b = io.read_byte
          raise ProtocolError.new("Unexpected EOF reading INT8") unless b
          b.to_i8!
        end

        def write_bool(io : IO, value : Bool) : Nil
          io.write_byte(value ? 1_u8 : 0_u8)
        end

        def read_bool(io : IO) : Bool
          b = io.read_byte
          raise ProtocolError.new("Unexpected EOF reading BOOLEAN") unless b
          b != 0_u8
        end

        def write_i16(io : IO, value : Int16) : Nil
          io.write_bytes(value, IO::ByteFormat::BigEndian)
        end

        def read_i16(io : IO) : Int16
          io.read_bytes(Int16, IO::ByteFormat::BigEndian)
        rescue IO::EOFError
          raise ProtocolError.new("Unexpected EOF reading INT16")
        end

        def write_i32(io : IO, value : Int32) : Nil
          io.write_bytes(value, IO::ByteFormat::BigEndian)
        end

        def read_i32(io : IO) : Int32
          io.read_bytes(Int32, IO::ByteFormat::BigEndian)
        rescue IO::EOFError
          raise ProtocolError.new("Unexpected EOF reading INT32")
        end

        def write_u32(io : IO, value : UInt32) : Nil
          io.write_bytes(value, IO::ByteFormat::BigEndian)
        end

        def read_u32(io : IO) : UInt32
          io.read_bytes(UInt32, IO::ByteFormat::BigEndian)
        rescue IO::EOFError
          raise ProtocolError.new("Unexpected EOF reading UINT32")
        end

        def write_i64(io : IO, value : Int64) : Nil
          io.write_bytes(value, IO::ByteFormat::BigEndian)
        end

        def read_i64(io : IO) : Int64
          io.read_bytes(Int64, IO::ByteFormat::BigEndian)
        rescue IO::EOFError
          raise ProtocolError.new("Unexpected EOF reading INT64")
        end

        def write_string(io : IO, value : String) : Nil
          bytes = value.to_slice
          raise ProtocolError.new("Kafka STRING exceeds Int16::MAX (#{bytes.size})") if bytes.size > Int16::MAX
          write_i16(io, bytes.size.to_i16)
          io.write(bytes)
        end

        def read_string(io : IO) : String
          len = read_i16(io)
          raise ProtocolError.new("Invalid negative Kafka STRING length: #{len}") if len < 0
          return "" if len == 0
          buf = Bytes.new(len)
          io.read_fully(buf)
          String.new(buf)
        rescue IO::EOFError
          raise ProtocolError.new("Unexpected EOF reading STRING")
        end

        def write_nullable_string(io : IO, value : String?) : Nil
          if value.nil?
            write_i16(io, -1_i16)
          else
            write_string(io, value)
          end
        end

        def read_nullable_string(io : IO) : String?
          len = read_i16(io)
          return nil if len < 0
          return "" if len == 0
          buf = Bytes.new(len)
          io.read_fully(buf)
          String.new(buf)
        rescue IO::EOFError
          raise ProtocolError.new("Unexpected EOF reading NULLABLE_STRING")
        end

        def write_bytes(io : IO, value : Bytes) : Nil
          write_i32(io, value.size.to_i32)
          io.write(value)
        end

        def read_bytes(io : IO) : Bytes
          len = read_i32(io)
          raise ProtocolError.new("Invalid negative Kafka BYTES length: #{len}") if len < 0
          return Bytes.empty if len == 0
          buf = Bytes.new(len)
          io.read_fully(buf)
          buf
        rescue IO::EOFError
          raise ProtocolError.new("Unexpected EOF reading BYTES")
        end

        def write_nullable_bytes(io : IO, value : Bytes?) : Nil
          if value.nil?
            write_i32(io, -1_i32)
          else
            write_bytes(io, value)
          end
        end

        def read_nullable_bytes(io : IO) : Bytes?
          len = read_i32(io)
          return nil if len < 0
          return Bytes.empty if len == 0
          buf = Bytes.new(len)
          io.read_fully(buf)
          buf
        rescue IO::EOFError
          raise ProtocolError.new("Unexpected EOF reading NULLABLE_BYTES")
        end

        # ZigZag-encoded signed 32-bit varint (Kafka RecordBatch v2).
        def zigzag_encode_i32(value : Int32) : UInt32
          ((value << 1) ^ (value >> 31)).to_u32!
        end

        def zigzag_decode_i32(encoded : UInt32) : Int32
          (encoded >> 1).to_i32! ^ -(encoded & 1_u32).to_i32!
        end

        # ZigZag-encoded signed 64-bit varlong (Kafka RecordBatch v2).
        def zigzag_encode_i64(value : Int64) : UInt64
          ((value << 1) ^ (value >> 63)).to_u64!
        end

        def zigzag_decode_i64(encoded : UInt64) : Int64
          (encoded >> 1).to_i64! ^ -(encoded & 1_u64).to_i64!
        end

        def write_varint(io : IO, value : Int32) : Nil
          v = zigzag_encode_i32(value)
          while (v & ~0x7F_u32) != 0
            io.write_byte(((v & 0x7F_u32) | 0x80_u32).to_u8)
            v >>= 7
          end
          io.write_byte(v.to_u8)
        end

        def read_varint(io : IO) : Int32
          result = 0_u32
          shift = 0
          loop do
            b = io.read_byte
            raise ProtocolError.new("Unexpected EOF reading varint") unless b
            result |= (b & 0x7F_u8).to_u32 << shift
            break if (b & 0x80_u8) == 0
            shift += 7
            raise ProtocolError.new("Varint overflow (exceeded 32 bits)") if shift >= 35
          end
          zigzag_decode_i32(result)
        end

        def write_varlong(io : IO, value : Int64) : Nil
          v = zigzag_encode_i64(value)
          while (v & ~0x7F_u64) != 0
            io.write_byte(((v & 0x7F_u64) | 0x80_u64).to_u8)
            v >>= 7
          end
          io.write_byte(v.to_u8)
        end

        def read_varlong(io : IO) : Int64
          result = 0_u64
          shift = 0
          loop do
            b = io.read_byte
            raise ProtocolError.new("Unexpected EOF reading varlong") unless b
            result |= (b & 0x7F_u8).to_u64 << shift
            break if (b & 0x80_u8) == 0
            shift += 7
            raise ProtocolError.new("Varlong overflow (exceeded 64 bits)") if shift >= 70
          end
          zigzag_decode_i64(result)
        end

        # Writes a length-prefixed Kafka TCP frame (`INT32 size` + payload).
        def write_frame(io : IO, payload : Bytes) : Nil
          write_i32(io, payload.size.to_i32)
          io.write(payload)
          io.flush
        end

        # Reads a length-prefixed Kafka TCP frame (`INT32 size` + payload).
        def read_frame(io : IO) : Bytes
          size = read_i32(io)
          if size < 0 || size > MAX_FRAME_SIZE
            raise ProtocolError.new("Invalid Kafka frame size: #{size}")
          end
          buf = Bytes.new(size)
          io.read_fully(buf)
          buf
        rescue IO::EOFError
          raise ProtocolError.new("Unexpected EOF reading Kafka frame")
        end
      end

      # ------------------------------------------------------------------------
      # Request & Response Headers
      # ------------------------------------------------------------------------

      struct RequestHeader
        getter api_key : Int16
        getter api_version : Int16
        getter correlation_id : Int32
        getter client_id : String?

        def initialize(@api_key : Int16, @api_version : Int16, @correlation_id : Int32, @client_id : String? = nil)
        end

        def encode(io : IO) : Nil
          Wire.write_i16(io, @api_key)
          Wire.write_i16(io, @api_version)
          Wire.write_i32(io, @correlation_id)
          Wire.write_nullable_string(io, @client_id)
        end

        def self.decode(io : IO) : self
          new(
            Wire.read_i16(io),
            Wire.read_i16(io),
            Wire.read_i32(io),
            Wire.read_nullable_string(io),
          )
        end
      end

      struct ResponseHeader
        getter correlation_id : Int32

        def initialize(@correlation_id : Int32)
        end

        def encode(io : IO) : Nil
          Wire.write_i32(io, @correlation_id)
        end

        def self.decode(io : IO) : self
          new(Wire.read_i32(io))
        end
      end

      # ------------------------------------------------------------------------
      # Kafka RecordBatch v2 (magic = 2) with CRC32C + ZigZag Varint Codec
      # ------------------------------------------------------------------------

      struct DecodedRecord
        getter offset : Int64
        getter timestamp : Int64
        getter key : Bytes?
        getter value : Bytes?
        getter headers : Array(KafkaHeader)

        def initialize(
          @offset : Int64,
          @timestamp : Int64,
          @key : Bytes?,
          @value : Bytes?,
          @headers : Array(KafkaHeader),
        )
        end
      end

      struct DecodedRecordBatch
        getter base_offset : Int64
        getter partition_leader_epoch : Int32
        getter magic : Int8
        getter crc : UInt32
        getter attributes : Int16
        getter last_offset_delta : Int32
        getter first_timestamp : Int64
        getter max_timestamp : Int64
        getter producer_id : Int64
        getter producer_epoch : Int16
        getter base_sequence : Int32
        getter records : Array(DecodedRecord)

        def initialize(
          @base_offset : Int64,
          @partition_leader_epoch : Int32,
          @magic : Int8,
          @crc : UInt32,
          @attributes : Int16,
          @last_offset_delta : Int32,
          @first_timestamp : Int64,
          @max_timestamp : Int64,
          @producer_id : Int64,
          @producer_epoch : Int16,
          @base_sequence : Int32,
          @records : Array(DecodedRecord),
        )
        end

        def compression_codec : Int16
          @attributes & 0x07_i16
        end

        def control_batch? : Bool
          (@attributes & RecordBatchV2::CONTROL_BATCH_BIT) != 0_i16
        end
      end

      module RecordBatchV2
        extend self

        MAGIC             =   2_i8
        MIN_BATCH_BODY    = 49_i32 # leader_epoch(4) + magic(1) + crc(4) + attrs(2) + last_delta(4) + first_ts(8) + max_ts(8) + pid(8) + pepoch(2) + bseq(4) + count(4)
        HEADER_SIZE       = 61_i32 # 12 + MIN_BATCH_BODY
        COMPRESSION_NONE  =  0_i16
        COMPRESSION_GZIP  =  1_i16
        CONTROL_BATCH_BIT = 0x20_i16
        EMPTY_HEADERS     = [] of KafkaHeader

        @[AlwaysInline]
        private def uvarint32_size(v : UInt32) : Int32
          if v < 0x80_u32
            1
          elsif v < 0x4000_u32
            2
          elsif v < 0x200000_u32
            3
          elsif v < 0x10000000_u32
            4
          else
            5
          end
        end

        @[AlwaysInline]
        private def uvarint64_size(v : UInt64) : Int32
          return 1 if v < 0x80_u64
          return 2 if v < 0x4000_u64
          return 3 if v < 0x200000_u64
          return 4 if v < 0x10000000_u64
          n = 5
          v >>= 28
          while v >= 0x80_u64
            v >>= 7
            n += 1
          end
          n
        end

        @[AlwaysInline]
        private def varint_size(value : Int32) : Int32
          uvarint32_size(Wire.zigzag_encode_i32(value))
        end

        @[AlwaysInline]
        private def varlong_size(value : Int64) : Int32
          uvarint64_size(Wire.zigzag_encode_i64(value))
        end

        @[AlwaysInline]
        private def write_varint_ptr(dst : Pointer(UInt8), pos : Int32, value : Int32) : Int32
          v = Wire.zigzag_encode_i32(value)
          if v < 0x80_u32
            dst[pos] = v.to_u8
            return pos + 1
          end
          p = pos
          while (v & ~0x7F_u32) != 0_u32
            dst[p] = ((v & 0x7F_u32) | 0x80_u32).to_u8
            p += 1
            v >>= 7
          end
          dst[p] = v.to_u8
          p + 1
        end

        @[AlwaysInline]
        private def write_varlong_ptr(dst : Pointer(UInt8), pos : Int32, value : Int64) : Int32
          v = Wire.zigzag_encode_i64(value)
          if v < 0x80_u64
            dst[pos] = v.to_u8
            return pos + 1
          end
          p = pos
          while (v & ~0x7F_u64) != 0_u64
            dst[p] = ((v & 0x7F_u64) | 0x80_u64).to_u8
            p += 1
            v >>= 7
          end
          dst[p] = v.to_u8
          p + 1
        end

        @[AlwaysInline]
        private def write_be_i16(dst : Pointer(UInt8), pos : Int32, value : Int16) : Nil
          v = IO::ByteFormat::BigEndian.encode(value, Bytes.new(dst + pos, 2))
        end

        @[AlwaysInline]
        private def write_be_i32(dst : Pointer(UInt8), pos : Int32, value : Int32) : Nil
          IO::ByteFormat::BigEndian.encode(value, Bytes.new(dst + pos, 4))
        end

        @[AlwaysInline]
        private def write_be_u32(dst : Pointer(UInt8), pos : Int32, value : UInt32) : Nil
          IO::ByteFormat::BigEndian.encode(value, Bytes.new(dst + pos, 4))
        end

        @[AlwaysInline]
        private def write_be_i64(dst : Pointer(UInt8), pos : Int32, value : Int64) : Nil
          IO::ByteFormat::BigEndian.encode(value, Bytes.new(dst + pos, 8))
        end

        @[AlwaysInline]
        private def read_be_i16(src : Pointer(UInt8), pos : Int32) : Int16
          IO::ByteFormat::BigEndian.decode(Int16, Bytes.new(src + pos, 2))
        end

        @[AlwaysInline]
        private def read_be_i32(src : Pointer(UInt8), pos : Int32) : Int32
          IO::ByteFormat::BigEndian.decode(Int32, Bytes.new(src + pos, 4))
        end

        @[AlwaysInline]
        private def read_be_u32(src : Pointer(UInt8), pos : Int32) : UInt32
          IO::ByteFormat::BigEndian.decode(UInt32, Bytes.new(src + pos, 4))
        end

        @[AlwaysInline]
        private def read_be_i64(src : Pointer(UInt8), pos : Int32) : Int64
          IO::ByteFormat::BigEndian.decode(Int64, Bytes.new(src + pos, 8))
        end

        @[AlwaysInline]
        private def read_varint_ptr(ptr : Pointer(UInt8), pos : Int32, limit : Int32) : {Int32, Int32}
          raise ProtocolError.new("Unexpected EOF reading varint") if pos >= limit
          b0 = ptr[pos]
          if (b0 & 0x80_u8) == 0_u8
            return {Wire.zigzag_decode_i32(b0.to_u32), pos + 1}
          end
          result = (b0 & 0x7F_u8).to_u32
          shift = 7
          p = pos + 1
          loop do
            raise ProtocolError.new("Unexpected EOF reading varint") if p >= limit
            b = ptr[p]
            p += 1
            result |= (b & 0x7F_u8).to_u32 << shift
            break if (b & 0x80_u8) == 0_u8
            shift += 7
            raise ProtocolError.new("Varint overflow (exceeded 32 bits)") if shift >= 35
          end
          {Wire.zigzag_decode_i32(result), p}
        end

        @[AlwaysInline]
        private def read_varlong_ptr(ptr : Pointer(UInt8), pos : Int32, limit : Int32) : {Int64, Int32}
          raise ProtocolError.new("Unexpected EOF reading varlong") if pos >= limit
          b0 = ptr[pos]
          if (b0 & 0x80_u8) == 0_u8
            return {Wire.zigzag_decode_i64(b0.to_u64), pos + 1}
          end
          result = (b0 & 0x7F_u8).to_u64
          shift = 7
          p = pos + 1
          loop do
            raise ProtocolError.new("Unexpected EOF reading varlong") if p >= limit
            b = ptr[p]
            p += 1
            result |= (b & 0x7F_u8).to_u64 << shift
            break if (b & 0x80_u8) == 0_u8
            shift += 7
            raise ProtocolError.new("Varlong overflow (exceeded 64 bits)") if shift >= 70
          end
          {Wire.zigzag_decode_i64(result), p}
        end

        private def write_records_into(
          dst : Pointer(UInt8),
          start_pos : Int32,
          records : Array(KafkaRecord),
          first_timestamp : Int64,
          body_lens : Pointer(Int32),
        ) : Int32
          pos = start_pos
          recs_ptr = records.to_unsafe
          n = records.size
          n.times do |idx|
            rec = recs_ptr[idx]
            ts_delta = rec.timestamp - first_timestamp
            key = rec.key
            val = rec.value
            hdrs = rec.headers

            pos = write_varint_ptr(dst, pos, body_lens[idx])
            dst[pos] = 0_u8 # record attributes
            pos += 1
            pos = write_varlong_ptr(dst, pos, ts_delta)
            pos = write_varint_ptr(dst, pos, idx)

            if key
              klen = key.size
              pos = write_varint_ptr(dst, pos, klen)
              if klen > 0
                Intrinsics.memcpy((dst + pos).as(Void*), key.to_unsafe.as(Void*), klen.to_u64, false)
                pos += klen
              end
            else
              dst[pos] = 1_u8 # zigzag(-1) == 1
              pos += 1
            end

            if val
              vlen = val.size
              pos = write_varint_ptr(dst, pos, vlen)
              if vlen > 0
                Intrinsics.memcpy((dst + pos).as(Void*), val.to_unsafe.as(Void*), vlen.to_u64, false)
                pos += vlen
              end
            else
              dst[pos] = 1_u8 # zigzag(-1) == 1
              pos += 1
            end

            pos = write_varint_ptr(dst, pos, hdrs.size)
            hdrs.each do |hdr|
              hks = hdr.key.bytesize
              pos = write_varint_ptr(dst, pos, hks)
              if hks > 0
                Intrinsics.memcpy((dst + pos).as(Void*), hdr.key.to_unsafe.as(Void*), hks.to_u64, false)
                pos += hks
              end
              if hv = hdr.value
                hvlen = hv.size
                pos = write_varint_ptr(dst, pos, hvlen)
                if hvlen > 0
                  Intrinsics.memcpy((dst + pos).as(Void*), hv.to_unsafe.as(Void*), hvlen.to_u64, false)
                  pos += hvlen
                end
              else
                dst[pos] = 1_u8
                pos += 1
              end
            end
          end
          pos
        end

        def encode(
          records : Array(KafkaRecord),
          base_offset : Int64 = 0_i64,
          partition_leader_epoch : Int32 = 0_i32,
          attributes : Int16 = 0_i16,
          producer_id : Int64 = -1_i64,
          producer_epoch : Int16 = -1_i16,
          base_sequence : Int32 = -1_i32,
        ) : Bytes
          compression = attributes & 0x07_i16
          unless compression == COMPRESSION_NONE || compression == COMPRESSION_GZIP
            raise ProtocolError.new("Unsupported Kafka RecordBatch v2 compression codec for encode: #{compression}")
          end

          n = records.size
          first_timestamp = n == 0 ? 0_i64 : records[0].timestamp
          max_timestamp = first_timestamp
          total_records_bytes = 0
          body_lens = Slice(Int32).new(n, 0)
          bl_ptr = body_lens.to_unsafe
          recs_ptr = records.to_unsafe
          n.times do |idx|
            rec = recs_ptr[idx]
            ts = rec.timestamp
            max_timestamp = ts if ts > max_timestamp
            ts_delta = ts - first_timestamp
            key = rec.key
            val = rec.value
            hdrs = rec.headers
            body_len = 1 + varlong_size(ts_delta) + varint_size(idx)
            body_len += key ? (varint_size(key.size) + key.size) : 1
            body_len += val ? (varint_size(val.size) + val.size) : 1
            body_len += varint_size(hdrs.size)
            hdrs.each do |hdr|
              hks = hdr.key.bytesize
              body_len += varint_size(hks) + hks
              if hv = hdr.value
                body_len += varint_size(hv.size) + hv.size
              else
                body_len += 1
              end
            end
            bl_ptr[idx] = body_len
            total_records_bytes += varint_size(body_len) + body_len
          end
          last_offset_delta = n == 0 ? 0_i32 : (n - 1).to_i32

          if compression == COMPRESSION_NONE
            # Single exact allocation for the entire RecordBatch v2 frame!
            out = Bytes.new(HEADER_SIZE + total_records_bytes)
            dst = out.to_unsafe
            write_records_into(dst, HEADER_SIZE, records, first_timestamp, bl_ptr)

            batch_length = (MIN_BATCH_BODY + total_records_bytes).to_i32
            write_be_i64(dst, 0, base_offset)
            write_be_i32(dst, 8, batch_length)
            write_be_i32(dst, 12, partition_leader_epoch)
            dst[16] = MAGIC.to_u8!
            write_be_i16(dst, 21, attributes)
            write_be_i32(dst, 23, last_offset_delta)
            write_be_i64(dst, 27, first_timestamp)
            write_be_i64(dst, 35, max_timestamp)
            write_be_i64(dst, 43, producer_id)
            write_be_i16(dst, 51, producer_epoch)
            write_be_i32(dst, 53, base_sequence)
            write_be_i32(dst, 57, n.to_i32)

            crc = Crc32c.checksum(Bytes.new(dst + 21, 40 + total_records_bytes))
            write_be_u32(dst, 17, crc)
            out
          else
            raw_records = Bytes.new(total_records_bytes)
            write_records_into(raw_records.to_unsafe, 0, records, first_timestamp, bl_ptr) if total_records_bytes > 0

            # Pre-allocate output buffer with 61-byte header space, compress directly after header
            out_io = IO::Memory.new(HEADER_SIZE + Math.max(64, total_records_bytes // 3))
            out_io.write(StaticArray(UInt8, 61).new(0_u8).to_slice)
            Compress::Gzip::Writer.open(out_io, level: Compress::Deflate::BEST_SPEED) do |gz|
              gz.write(raw_records) if total_records_bytes > 0
            end

            out_slice = out_io.to_slice
            dst = out_slice.to_unsafe
            crc_body_len = out_slice.size - 21
            batch_length = (9 + crc_body_len).to_i32

            write_be_i64(dst, 0, base_offset)
            write_be_i32(dst, 8, batch_length)
            write_be_i32(dst, 12, partition_leader_epoch)
            dst[16] = MAGIC.to_u8!
            write_be_i16(dst, 21, attributes)
            write_be_i32(dst, 23, last_offset_delta)
            write_be_i64(dst, 27, first_timestamp)
            write_be_i64(dst, 35, max_timestamp)
            write_be_i64(dst, 43, producer_id)
            write_be_i16(dst, 51, producer_epoch)
            write_be_i32(dst, 53, base_sequence)
            write_be_i32(dst, 57, n.to_i32)

            crc = Crc32c.checksum(Bytes.new(dst + 21, crc_body_len))
            write_be_u32(dst, 17, crc)
            out_slice
          end
        end

        MAX_DECOMPRESSED_BATCH_BYTES = 128 * 1024 * 1024

        def decode_all(bytes : Bytes) : Array(DecodedRecordBatch)
          batches = [] of DecodedRecordBatch
          return batches if bytes.empty?

          ptr = bytes.to_unsafe
          total = bytes.size
          pos = 0

          while (total - pos) >= 12
            base_offset = read_be_i64(ptr, pos)
            batch_length = read_be_i32(ptr, pos + 8)
            pos += 12

            if batch_length < MIN_BATCH_BODY
              raise ProtocolError.new("Invalid RecordBatch v2 batch_length: #{batch_length}")
            end

            if (total - pos) < batch_length
              # Kafka Fetch responses may truncate a trailing partial batch at max_bytes.
              break unless batches.empty?
              raise ProtocolError.new("Truncated RecordBatch v2: expected #{batch_length} bytes, got #{total - pos}")
            end

            leader_epoch = read_be_i32(ptr, pos)
            magic = ptr[pos + 4].to_i8!
            unless magic == MAGIC
              raise ProtocolError.new("Unsupported Kafka record batch magic: #{magic} (expected 2)")
            end

            expected_crc = read_be_u32(ptr, pos + 5)
            crc_body_start = pos + 9
            crc_body_len = batch_length - 9
            pos += batch_length

            crc_body = Bytes.new(ptr + crc_body_start, crc_body_len)
            actual_crc = Crc32c.checksum(crc_body)
            unless actual_crc == expected_crc
              raise CorruptBatchError.new(
                "Kafka RecordBatch v2 CRC32C mismatch: expected 0x#{expected_crc.to_s(16)}, got 0x#{actual_crc.to_s(16)}",
                ERR_CORRUPT_MESSAGE,
              )
            end

            bptr = ptr + crc_body_start
            attributes = read_be_i16(bptr, 0)
            compression = attributes & 0x07_i16

            last_offset_delta = read_be_i32(bptr, 2)
            first_timestamp = read_be_i64(bptr, 6)
            max_timestamp = read_be_i64(bptr, 14)
            producer_id = read_be_i64(bptr, 22)
            producer_epoch = read_be_i16(bptr, 30)
            base_sequence = read_be_i32(bptr, 32)
            records_count = read_be_i32(bptr, 36)

            raise ProtocolError.new("Negative records_count in RecordBatch v2: #{records_count}") if records_count < 0

            rec_buf : Bytes = case compression
                              when COMPRESSION_NONE
                                Bytes.new(bptr + 40, crc_body_len - 40)
                              when COMPRESSION_GZIP
                                compressed_slice = Bytes.new(bptr + 40, crc_body_len - 40)
                                begin
                                  out_io = IO::Memory.new(Math.min(Math.max(256, compressed_slice.size * 4), 65_536))
                                  chunk = Bytes.new(16_384)
                                  total_decomp = 0_i64
                                  Compress::Gzip::Reader.open(IO::Memory.new(compressed_slice, writable: false)) do |gz|
                                    loop do
                                      n = gz.read(chunk)
                                      break if n == 0
                                      total_decomp += n.to_i64
                                      if total_decomp > MAX_DECOMPRESSED_BATCH_BYTES.to_i64
                                        raise ProtocolError.new("Decompressed Kafka gzip RecordBatch v2 exceeds limit #{MAX_DECOMPRESSED_BATCH_BYTES}")
                                      end
                                      out_io.write(chunk[0, n])
                                    end
                                  end
                                  out_io.to_slice
                                rescue ex : Compress::Gzip::Error | IO::Error
                                  raise ProtocolError.new("Failed to decompress gzip RecordBatch v2: #{ex.message}")
                                end
                              else
                                raise ProtocolError.new("Unsupported Kafka RecordBatch v2 compression codec: #{compression}")
                              end

            rptr = rec_buf.to_unsafe
            rlen = rec_buf.size
            rpos = 0

            # Each Kafka v2 record requires at least 6 bytes (len, attrs, tsDelta, offDelta, keyLen, valLen, hdrCount).
            if records_count.to_i64 * 6_i64 > rlen.to_i64
              raise ProtocolError.new("Corrupt RecordBatch v2 records_count #{records_count} exceeds payload size #{rlen}")
            end
            records = Array(DecodedRecord).new(records_count)
            last_hk : String? = nil
            last_single_hdr : Array(KafkaHeader)? = nil

            records_count.times do
              rec_len, rpos = read_varint_ptr(rptr, rpos, rlen)
              raise ProtocolError.new("Invalid RecordBatch v2 record length: #{rec_len}") if rec_len < 0
              rec_start = rpos

              raise ProtocolError.new("Unexpected EOF reading INT8") if rpos >= rlen
              rpos += 1 # _rec_attrs

              ts_delta, rpos = read_varlong_ptr(rptr, rpos, rlen)
              offset_delta, rpos = read_varint_ptr(rptr, rpos, rlen)

              key_len, rpos = read_varint_ptr(rptr, rpos, rlen)
              key : Bytes? = if key_len < 0
                nil
              elsif key_len == 0
                Bytes.empty
              else
                raise ProtocolError.new("Unexpected EOF reading record key") if rpos + key_len > rlen
                kb = Bytes.new(rptr + rpos, key_len)
                rpos += key_len
                kb
              end

              val_len, rpos = read_varint_ptr(rptr, rpos, rlen)
              val : Bytes? = if val_len < 0
                nil
              elsif val_len == 0
                Bytes.empty
              else
                raise ProtocolError.new("Unexpected EOF reading record value") if rpos + val_len > rlen
                vb = Bytes.new(rptr + rpos, val_len)
                rpos += val_len
                vb
              end

              hdr_count, rpos = read_varint_ptr(rptr, rpos, rlen)
              raise ProtocolError.new("Negative header count in RecordBatch v2: #{hdr_count}") if hdr_count < 0
              headers = if hdr_count == 0
                          EMPTY_HEADERS
                        elsif hdr_count == 1
                          hk_len, rpos = read_varint_ptr(rptr, rpos, rlen)
                          raise ProtocolError.new("Invalid negative header key length: #{hk_len}") if hk_len < 0
                          hk = if hk_len == 0
                                 ""
                               else
                                 raise ProtocolError.new("Unexpected EOF reading header key") if rpos + hk_len > rlen
                                 hk_ptr = rptr + rpos
                                 rpos += hk_len
                                 if (prev = last_hk) && prev.bytesize == hk_len &&
                                    LibC.memcmp(prev.to_unsafe.as(Void*), hk_ptr.as(Void*), hk_len.to_u64) == 0
                                   prev
                                 else
                                   s = String.new(hk_ptr, hk_len)
                                   last_hk = s
                                   s
                                 end
                               end

                          hv_len, rpos = read_varint_ptr(rptr, rpos, rlen)
                          hv1 : Bytes? = if hv_len < 0
                            nil
                          elsif hv_len == 0
                            Bytes.empty
                          else
                            raise ProtocolError.new("Unexpected EOF reading header value") if rpos + hv_len > rlen
                            hvb = Bytes.new(rptr + rpos, hv_len)
                            rpos += hv_len
                            hvb
                          end

                          # Fast reuse when consecutive records carry an identical single header (common in Kafka)
                          if (prev_arr = last_single_hdr) &&
                             prev_arr[0].key.same?(hk) &&
                             (
                               (hv1.nil? && prev_arr[0].value.nil?) ||
                               (hv1 && (pv = prev_arr[0].value) && hv1.size == pv.size &&
                                (hv1.size == 0 || LibC.memcmp(hv1.to_unsafe.as(Void*), pv.to_unsafe.as(Void*), hv1.size.to_u64) == 0))
                             )
                            prev_arr
                          else
                            arr = [KafkaHeader.new(hk, hv1)]
                            last_single_hdr = arr
                            arr
                          end
                        else
                          if hdr_count.to_i64 * 2_i64 > (rlen - rpos).to_i64
                            raise ProtocolError.new("Corrupt RecordBatch v2 header count #{hdr_count} exceeds remaining bytes #{rlen - rpos}")
                          end
                          hdrs = Array(KafkaHeader).new(hdr_count)
                          hdr_count.times do
                            hk_len, rpos = read_varint_ptr(rptr, rpos, rlen)
                            raise ProtocolError.new("Invalid negative header key length: #{hk_len}") if hk_len < 0
                            hk = if hk_len == 0
                                   ""
                                 else
                                   raise ProtocolError.new("Unexpected EOF reading header key") if rpos + hk_len > rlen
                                   hk_ptr = rptr + rpos
                                   rpos += hk_len
                                   if (prev = last_hk) && prev.bytesize == hk_len &&
                                      LibC.memcmp(prev.to_unsafe.as(Void*), hk_ptr.as(Void*), hk_len.to_u64) == 0
                                     prev
                                   else
                                     s = String.new(hk_ptr, hk_len)
                                     last_hk = s
                                     s
                                   end
                                 end

                            hv_len, rpos = read_varint_ptr(rptr, rpos, rlen)
                            hv : Bytes? = if hv_len < 0
                              nil
                            elsif hv_len == 0
                              Bytes.empty
                            else
                              raise ProtocolError.new("Unexpected EOF reading header value") if rpos + hv_len > rlen
                              hvb = Bytes.new(rptr + rpos, hv_len)
                              rpos += hv_len
                              hvb
                            end
                            hdrs << KafkaHeader.new(hk, hv)
                          end
                          hdrs
                        end

              # Advance to exact end of record in case trailing bytes exist
              if (rpos - rec_start) < rec_len
                rpos = rec_start + rec_len
              end

              records << DecodedRecord.new(
                offset: base_offset + offset_delta.to_i64,
                timestamp: first_timestamp + ts_delta,
                key: key,
                value: val,
                headers: headers,
              )
            end

            batches << DecodedRecordBatch.new(
              base_offset: base_offset,
              partition_leader_epoch: leader_epoch,
              magic: magic,
              crc: expected_crc,
              attributes: attributes,
              last_offset_delta: last_offset_delta,
              first_timestamp: first_timestamp,
              max_timestamp: max_timestamp,
              producer_id: producer_id,
              producer_epoch: producer_epoch,
              base_sequence: base_sequence,
              records: records,
            )
          end

          batches
        end
      end

      # ------------------------------------------------------------------------
      # ApiVersions (API Key 18, v0)
      # ------------------------------------------------------------------------

      struct ApiVersionRange
        getter api_key : Int16
        getter min_version : Int16
        getter max_version : Int16

        def initialize(@api_key : Int16, @min_version : Int16, @max_version : Int16)
        end
      end

      struct ApiVersionsRequest
        def encode(io : IO) : Nil
          # v0 request has an empty body
        end

        def self.decode(io : IO) : self
          new
        end
      end

      struct ApiVersionsResponse
        getter error_code : Int16
        getter api_versions : Array(ApiVersionRange)

        def initialize(@error_code : Int16, @api_versions : Array(ApiVersionRange))
        end

        def encode(io : IO) : Nil
          Wire.write_i16(io, @error_code)
          Wire.write_i32(io, @api_versions.size.to_i32)
          @api_versions.each do |v|
            Wire.write_i16(io, v.api_key)
            Wire.write_i16(io, v.min_version)
            Wire.write_i16(io, v.max_version)
          end
        end

        def self.decode(io : IO) : self
          err = Wire.read_i16(io)
          count = Wire.read_i32(io)
          versions = Array(ApiVersionRange).new(Math.max(count, 0))
          count.times do
            versions << ApiVersionRange.new(Wire.read_i16(io), Wire.read_i16(io), Wire.read_i16(io))
          end
          new(err, versions)
        end
      end

      # ------------------------------------------------------------------------
      # Metadata (API Key 3, v1)
      # ------------------------------------------------------------------------

      struct BrokerMetadata
        getter node_id : Int32
        getter host : String
        getter port : Int32
        getter rack : String?

        def initialize(@node_id : Int32, @host : String, @port : Int32, @rack : String? = nil)
        end
      end

      struct PartitionMetadata
        getter error_code : Int16
        getter partition_index : Int32
        getter leader_id : Int32
        getter replica_nodes : Array(Int32)
        getter isr_nodes : Array(Int32)

        def initialize(
          @error_code : Int16,
          @partition_index : Int32,
          @leader_id : Int32,
          @replica_nodes : Array(Int32),
          @isr_nodes : Array(Int32),
        )
        end
      end

      struct TopicMetadata
        getter error_code : Int16
        getter name : String
        getter? is_internal : Bool
        getter partitions : Array(PartitionMetadata)

        def initialize(
          @error_code : Int16,
          @name : String,
          @is_internal : Bool,
          @partitions : Array(PartitionMetadata),
        )
        end
      end

      struct MetadataRequest
        getter topics : Array(String)?

        def initialize(@topics : Array(String)? = nil)
        end

        def encode(io : IO) : Nil
          if ts = @topics
            Wire.write_i32(io, ts.size.to_i32)
            ts.each { |t| Wire.write_string(io, t) }
          else
            Wire.write_i32(io, -1_i32)
          end
        end

        def self.decode(io : IO) : self
          count = Wire.read_i32(io)
          if count < 0
            new(nil)
          else
            topics = Array(String).new(count) { Wire.read_string(io) }
            new(topics)
          end
        end
      end

      struct MetadataResponse
        getter brokers : Array(BrokerMetadata)
        getter controller_id : Int32
        getter topics : Array(TopicMetadata)

        def initialize(@brokers : Array(BrokerMetadata), @controller_id : Int32, @topics : Array(TopicMetadata))
        end

        def encode(io : IO) : Nil
          Wire.write_i32(io, @brokers.size.to_i32)
          @brokers.each do |b|
            Wire.write_i32(io, b.node_id)
            Wire.write_string(io, b.host)
            Wire.write_i32(io, b.port)
            Wire.write_nullable_string(io, b.rack)
          end
          Wire.write_i32(io, @controller_id)
          Wire.write_i32(io, @topics.size.to_i32)
          @topics.each do |t|
            Wire.write_i16(io, t.error_code)
            Wire.write_string(io, t.name)
            Wire.write_bool(io, t.is_internal?)
            Wire.write_i32(io, t.partitions.size.to_i32)
            t.partitions.each do |p|
              Wire.write_i16(io, p.error_code)
              Wire.write_i32(io, p.partition_index)
              Wire.write_i32(io, p.leader_id)
              Wire.write_i32(io, p.replica_nodes.size.to_i32)
              p.replica_nodes.each { |r| Wire.write_i32(io, r) }
              Wire.write_i32(io, p.isr_nodes.size.to_i32)
              p.isr_nodes.each { |r| Wire.write_i32(io, r) }
            end
          end
        end

        def self.decode(io : IO) : self
          b_count = Wire.read_i32(io)
          brokers = Array(BrokerMetadata).new(Math.max(b_count, 0)) do
            BrokerMetadata.new(
              Wire.read_i32(io),
              Wire.read_string(io),
              Wire.read_i32(io),
              Wire.read_nullable_string(io),
            )
          end
          controller_id = Wire.read_i32(io)
          t_count = Wire.read_i32(io)
          topics = Array(TopicMetadata).new(Math.max(t_count, 0)) do
            t_err = Wire.read_i16(io)
            t_name = Wire.read_string(io)
            is_int = Wire.read_bool(io)
            p_count = Wire.read_i32(io)
            parts = Array(PartitionMetadata).new(Math.max(p_count, 0)) do
              p_err = Wire.read_i16(io)
              p_idx = Wire.read_i32(io)
              leader = Wire.read_i32(io)
              r_count = Wire.read_i32(io)
              replicas = Array(Int32).new(Math.max(r_count, 0)) { Wire.read_i32(io) }
              i_count = Wire.read_i32(io)
              isr = Array(Int32).new(Math.max(i_count, 0)) { Wire.read_i32(io) }
              PartitionMetadata.new(p_err, p_idx, leader, replicas, isr)
            end
            TopicMetadata.new(t_err, t_name, is_int, parts)
          end
          new(brokers, controller_id, topics)
        end
      end

      # ------------------------------------------------------------------------
      # Produce (API Key 0, v3)
      # ------------------------------------------------------------------------

      struct ProducePartitionData
        getter index : Int32
        getter records : Bytes?

        def initialize(@index : Int32, @records : Bytes?)
        end
      end

      struct ProduceTopicData
        getter name : String
        getter partitions : Array(ProducePartitionData)

        def initialize(@name : String, @partitions : Array(ProducePartitionData))
        end
      end

      struct ProduceRequest
        getter transactional_id : String?
        getter acks : Int16
        getter timeout_ms : Int32
        getter topic_data : Array(ProduceTopicData)

        def initialize(
          @topic_data : Array(ProduceTopicData),
          @acks : Int16 = 1_i16,
          @timeout_ms : Int32 = 5_000_i32,
          @transactional_id : String? = nil,
        )
        end

        def encode(io : IO) : Nil
          Wire.write_nullable_string(io, @transactional_id)
          Wire.write_i16(io, @acks)
          Wire.write_i32(io, @timeout_ms)
          Wire.write_i32(io, @topic_data.size.to_i32)
          @topic_data.each do |td|
            Wire.write_string(io, td.name)
            Wire.write_i32(io, td.partitions.size.to_i32)
            td.partitions.each do |pd|
              Wire.write_i32(io, pd.index)
              Wire.write_nullable_bytes(io, pd.records)
            end
          end
        end

        def self.decode(io : IO) : self
          tx_id = Wire.read_nullable_string(io)
          acks = Wire.read_i16(io)
          timeout_ms = Wire.read_i32(io)
          t_count = Wire.read_i32(io)
          topics = Array(ProduceTopicData).new(Math.max(t_count, 0)) do
            name = Wire.read_string(io)
            p_count = Wire.read_i32(io)
            parts = Array(ProducePartitionData).new(Math.max(p_count, 0)) do
              ProducePartitionData.new(Wire.read_i32(io), Wire.read_nullable_bytes(io))
            end
            ProduceTopicData.new(name, parts)
          end
          new(topics, acks, timeout_ms, tx_id)
        end
      end

      struct ProducePartitionResponse
        getter index : Int32
        getter error_code : Int16
        getter base_offset : Int64
        getter log_append_time_ms : Int64

        def initialize(
          @index : Int32,
          @error_code : Int16,
          @base_offset : Int64,
          @log_append_time_ms : Int64 = -1_i64,
        )
        end
      end

      struct ProduceTopicResponse
        getter name : String
        getter partitions : Array(ProducePartitionResponse)

        def initialize(@name : String, @partitions : Array(ProducePartitionResponse))
        end
      end

      struct ProduceResponse
        getter responses : Array(ProduceTopicResponse)
        getter throttle_time_ms : Int32

        def initialize(@responses : Array(ProduceTopicResponse), @throttle_time_ms : Int32 = 0_i32)
        end

        def encode(io : IO) : Nil
          Wire.write_i32(io, @responses.size.to_i32)
          @responses.each do |tr|
            Wire.write_string(io, tr.name)
            Wire.write_i32(io, tr.partitions.size.to_i32)
            tr.partitions.each do |pr|
              Wire.write_i32(io, pr.index)
              Wire.write_i16(io, pr.error_code)
              Wire.write_i64(io, pr.base_offset)
              Wire.write_i64(io, pr.log_append_time_ms)
            end
          end
          Wire.write_i32(io, @throttle_time_ms)
        end

        def self.decode(io : IO) : self
          t_count = Wire.read_i32(io)
          responses = Array(ProduceTopicResponse).new(Math.max(t_count, 0)) do
            name = Wire.read_string(io)
            p_count = Wire.read_i32(io)
            parts = Array(ProducePartitionResponse).new(Math.max(p_count, 0)) do
              ProducePartitionResponse.new(
                Wire.read_i32(io),
                Wire.read_i16(io),
                Wire.read_i64(io),
                Wire.read_i64(io),
              )
            end
            ProduceTopicResponse.new(name, parts)
          end
          throttle_ms = Wire.read_i32(io)
          new(responses, throttle_ms)
        end
      end

      # ------------------------------------------------------------------------
      # Fetch (API Key 1, v4)
      # ------------------------------------------------------------------------

      struct FetchPartitionRequest
        getter partition : Int32
        getter fetch_offset : Int64
        getter partition_max_bytes : Int32

        def initialize(@partition : Int32, @fetch_offset : Int64, @partition_max_bytes : Int32)
        end
      end

      struct FetchTopicRequest
        getter topic : String
        getter partitions : Array(FetchPartitionRequest)

        def initialize(@topic : String, @partitions : Array(FetchPartitionRequest))
        end
      end

      struct FetchRequest
        getter replica_id : Int32
        getter max_wait_ms : Int32
        getter min_bytes : Int32
        getter max_bytes : Int32
        getter isolation_level : Int8
        getter topics : Array(FetchTopicRequest)

        def initialize(
          @topics : Array(FetchTopicRequest),
          @max_wait_ms : Int32 = 500_i32,
          @min_bytes : Int32 = 1_i32,
          @max_bytes : Int32 = 1_048_576_i32,
          @isolation_level : Int8 = 0_i8,
          @replica_id : Int32 = -1_i32,
        )
        end

        def encode(io : IO) : Nil
          Wire.write_i32(io, @replica_id)
          Wire.write_i32(io, @max_wait_ms)
          Wire.write_i32(io, @min_bytes)
          Wire.write_i32(io, @max_bytes)
          Wire.write_i8(io, @isolation_level)
          Wire.write_i32(io, @topics.size.to_i32)
          @topics.each do |t|
            Wire.write_string(io, t.topic)
            Wire.write_i32(io, t.partitions.size.to_i32)
            t.partitions.each do |p|
              Wire.write_i32(io, p.partition)
              Wire.write_i64(io, p.fetch_offset)
              Wire.write_i32(io, p.partition_max_bytes)
            end
          end
        end

        def self.decode(io : IO) : self
          replica_id = Wire.read_i32(io)
          max_wait_ms = Wire.read_i32(io)
          min_bytes = Wire.read_i32(io)
          max_bytes = Wire.read_i32(io)
          isolation = Wire.read_i8(io)
          t_count = Wire.read_i32(io)
          topics = Array(FetchTopicRequest).new(Math.max(t_count, 0)) do
            name = Wire.read_string(io)
            p_count = Wire.read_i32(io)
            parts = Array(FetchPartitionRequest).new(Math.max(p_count, 0)) do
              FetchPartitionRequest.new(Wire.read_i32(io), Wire.read_i64(io), Wire.read_i32(io))
            end
            FetchTopicRequest.new(name, parts)
          end
          new(topics, max_wait_ms, min_bytes, max_bytes, isolation, replica_id)
        end
      end

      struct AbortedTransaction
        getter producer_id : Int64
        getter first_offset : Int64

        def initialize(@producer_id : Int64, @first_offset : Int64)
        end
      end

      struct FetchPartitionResponse
        getter partition_index : Int32
        getter error_code : Int16
        getter high_watermark : Int64
        getter last_stable_offset : Int64
        getter aborted_transactions : Array(AbortedTransaction)?
        getter records : Bytes?

        def initialize(
          @partition_index : Int32,
          @error_code : Int16,
          @high_watermark : Int64,
          @last_stable_offset : Int64,
          @aborted_transactions : Array(AbortedTransaction)?,
          @records : Bytes?,
        )
        end
      end

      struct FetchTopicResponse
        getter topic : String
        getter partitions : Array(FetchPartitionResponse)

        def initialize(@topic : String, @partitions : Array(FetchPartitionResponse))
        end
      end

      struct FetchResponse
        getter throttle_time_ms : Int32
        getter responses : Array(FetchTopicResponse)

        def initialize(@responses : Array(FetchTopicResponse), @throttle_time_ms : Int32 = 0_i32)
        end

        def encode(io : IO) : Nil
          Wire.write_i32(io, @throttle_time_ms)
          Wire.write_i32(io, @responses.size.to_i32)
          @responses.each do |tr|
            Wire.write_string(io, tr.topic)
            Wire.write_i32(io, tr.partitions.size.to_i32)
            tr.partitions.each do |pr|
              Wire.write_i32(io, pr.partition_index)
              Wire.write_i16(io, pr.error_code)
              Wire.write_i64(io, pr.high_watermark)
              Wire.write_i64(io, pr.last_stable_offset)
              if aborted = pr.aborted_transactions
                Wire.write_i32(io, aborted.size.to_i32)
                aborted.each do |tx|
                  Wire.write_i64(io, tx.producer_id)
                  Wire.write_i64(io, tx.first_offset)
                end
              else
                Wire.write_i32(io, -1_i32)
              end
              Wire.write_nullable_bytes(io, pr.records)
            end
          end
        end

        def self.decode(io : IO) : self
          throttle_ms = Wire.read_i32(io)
          t_count = Wire.read_i32(io)
          responses = Array(FetchTopicResponse).new(Math.max(t_count, 0)) do
            topic = Wire.read_string(io)
            p_count = Wire.read_i32(io)
            parts = Array(FetchPartitionResponse).new(Math.max(p_count, 0)) do
              p_idx = Wire.read_i32(io)
              err = Wire.read_i16(io)
              hwm = Wire.read_i64(io)
              lso = Wire.read_i64(io)
              aborted_count = Wire.read_i32(io)
              aborted : Array(AbortedTransaction)? = if aborted_count < 0
                nil
              else
                Array(AbortedTransaction).new(aborted_count) do
                  AbortedTransaction.new(Wire.read_i64(io), Wire.read_i64(io))
                end
              end
              rec_bytes = Wire.read_nullable_bytes(io)
              FetchPartitionResponse.new(p_idx, err, hwm, lso, aborted, rec_bytes)
            end
            FetchTopicResponse.new(topic, parts)
          end
          new(responses, throttle_ms)
        end
      end

      # ------------------------------------------------------------------------
      # ListOffsets (API Key 2, v1)
      # ------------------------------------------------------------------------

      struct ListOffsetsPartitionRequest
        getter partition_index : Int32
        getter timestamp : Int64

        def initialize(@partition_index : Int32, @timestamp : Int64)
        end
      end

      struct ListOffsetsTopicRequest
        getter name : String
        getter partitions : Array(ListOffsetsPartitionRequest)

        def initialize(@name : String, @partitions : Array(ListOffsetsPartitionRequest))
        end
      end

      struct ListOffsetsRequest
        getter replica_id : Int32
        getter topics : Array(ListOffsetsTopicRequest)

        def initialize(@topics : Array(ListOffsetsTopicRequest), @replica_id : Int32 = -1_i32)
        end

        def encode(io : IO) : Nil
          Wire.write_i32(io, @replica_id)
          Wire.write_i32(io, @topics.size.to_i32)
          @topics.each do |t|
            Wire.write_string(io, t.name)
            Wire.write_i32(io, t.partitions.size.to_i32)
            t.partitions.each do |p|
              Wire.write_i32(io, p.partition_index)
              Wire.write_i64(io, p.timestamp)
            end
          end
        end

        def self.decode(io : IO) : self
          replica_id = Wire.read_i32(io)
          t_count = Wire.read_i32(io)
          topics = Array(ListOffsetsTopicRequest).new(Math.max(t_count, 0)) do
            name = Wire.read_string(io)
            p_count = Wire.read_i32(io)
            parts = Array(ListOffsetsPartitionRequest).new(Math.max(p_count, 0)) do
              ListOffsetsPartitionRequest.new(Wire.read_i32(io), Wire.read_i64(io))
            end
            ListOffsetsTopicRequest.new(name, parts)
          end
          new(topics, replica_id)
        end
      end

      struct ListOffsetsPartitionResponse
        getter partition_index : Int32
        getter error_code : Int16
        getter timestamp : Int64
        getter offset : Int64

        def initialize(@partition_index : Int32, @error_code : Int16, @timestamp : Int64, @offset : Int64)
        end
      end

      struct ListOffsetsTopicResponse
        getter name : String
        getter partitions : Array(ListOffsetsPartitionResponse)

        def initialize(@name : String, @partitions : Array(ListOffsetsPartitionResponse))
        end
      end

      struct ListOffsetsResponse
        getter topics : Array(ListOffsetsTopicResponse)

        def initialize(@topics : Array(ListOffsetsTopicResponse))
        end

        def encode(io : IO) : Nil
          Wire.write_i32(io, @topics.size.to_i32)
          @topics.each do |t|
            Wire.write_string(io, t.name)
            Wire.write_i32(io, t.partitions.size.to_i32)
            t.partitions.each do |p|
              Wire.write_i32(io, p.partition_index)
              Wire.write_i16(io, p.error_code)
              Wire.write_i64(io, p.timestamp)
              Wire.write_i64(io, p.offset)
            end
          end
        end

        def self.decode(io : IO) : self
          t_count = Wire.read_i32(io)
          topics = Array(ListOffsetsTopicResponse).new(Math.max(t_count, 0)) do
            name = Wire.read_string(io)
            p_count = Wire.read_i32(io)
            parts = Array(ListOffsetsPartitionResponse).new(Math.max(p_count, 0)) do
              ListOffsetsPartitionResponse.new(
                Wire.read_i32(io),
                Wire.read_i16(io),
                Wire.read_i64(io),
                Wire.read_i64(io),
              )
            end
            ListOffsetsTopicResponse.new(name, parts)
          end
          new(topics)
        end
      end

      # ------------------------------------------------------------------------
      # OffsetCommit (API Key 8, v2)
      # ------------------------------------------------------------------------

      struct OffsetCommitPartitionRequest
        getter partition_index : Int32
        getter committed_offset : Int64
        getter committed_metadata : String?

        def initialize(@partition_index : Int32, @committed_offset : Int64, @committed_metadata : String? = nil)
        end
      end

      struct OffsetCommitTopicRequest
        getter name : String
        getter partitions : Array(OffsetCommitPartitionRequest)

        def initialize(@name : String, @partitions : Array(OffsetCommitPartitionRequest))
        end
      end

      struct OffsetCommitRequest
        getter group_id : String
        getter generation_id : Int32
        getter member_id : String
        getter retention_time_ms : Int64
        getter topics : Array(OffsetCommitTopicRequest)

        def initialize(
          @group_id : String,
          @topics : Array(OffsetCommitTopicRequest),
          @generation_id : Int32 = -1_i32,
          @member_id : String = "",
          @retention_time_ms : Int64 = -1_i64,
        )
        end

        def encode(io : IO) : Nil
          Wire.write_string(io, @group_id)
          Wire.write_i32(io, @generation_id)
          Wire.write_string(io, @member_id)
          Wire.write_i64(io, @retention_time_ms)
          Wire.write_i32(io, @topics.size.to_i32)
          @topics.each do |t|
            Wire.write_string(io, t.name)
            Wire.write_i32(io, t.partitions.size.to_i32)
            t.partitions.each do |p|
              Wire.write_i32(io, p.partition_index)
              Wire.write_i64(io, p.committed_offset)
              Wire.write_nullable_string(io, p.committed_metadata)
            end
          end
        end

        def self.decode(io : IO) : self
          group_id = Wire.read_string(io)
          gen_id = Wire.read_i32(io)
          member_id = Wire.read_string(io)
          retention = Wire.read_i64(io)
          t_count = Wire.read_i32(io)
          topics = Array(OffsetCommitTopicRequest).new(Math.max(t_count, 0)) do
            name = Wire.read_string(io)
            p_count = Wire.read_i32(io)
            parts = Array(OffsetCommitPartitionRequest).new(Math.max(p_count, 0)) do
              OffsetCommitPartitionRequest.new(
                Wire.read_i32(io),
                Wire.read_i64(io),
                Wire.read_nullable_string(io),
              )
            end
            OffsetCommitTopicRequest.new(name, parts)
          end
          new(group_id, topics, gen_id, member_id, retention)
        end
      end

      struct OffsetCommitPartitionResponse
        getter partition_index : Int32
        getter error_code : Int16

        def initialize(@partition_index : Int32, @error_code : Int16)
        end
      end

      struct OffsetCommitTopicResponse
        getter name : String
        getter partitions : Array(OffsetCommitPartitionResponse)

        def initialize(@name : String, @partitions : Array(OffsetCommitPartitionResponse))
        end
      end

      struct OffsetCommitResponse
        getter topics : Array(OffsetCommitTopicResponse)

        def initialize(@topics : Array(OffsetCommitTopicResponse))
        end

        def encode(io : IO) : Nil
          Wire.write_i32(io, @topics.size.to_i32)
          @topics.each do |t|
            Wire.write_string(io, t.name)
            Wire.write_i32(io, t.partitions.size.to_i32)
            t.partitions.each do |p|
              Wire.write_i32(io, p.partition_index)
              Wire.write_i16(io, p.error_code)
            end
          end
        end

        def self.decode(io : IO) : self
          t_count = Wire.read_i32(io)
          topics = Array(OffsetCommitTopicResponse).new(Math.max(t_count, 0)) do
            name = Wire.read_string(io)
            p_count = Wire.read_i32(io)
            parts = Array(OffsetCommitPartitionResponse).new(Math.max(p_count, 0)) do
              OffsetCommitPartitionResponse.new(Wire.read_i32(io), Wire.read_i16(io))
            end
            OffsetCommitTopicResponse.new(name, parts)
          end
          new(topics)
        end
      end

      # ------------------------------------------------------------------------
      # OffsetFetch (API Key 9, v1)
      # ------------------------------------------------------------------------

      struct OffsetFetchTopicRequest
        getter name : String
        getter partition_indexes : Array(Int32)

        def initialize(@name : String, @partition_indexes : Array(Int32))
        end
      end

      struct OffsetFetchRequest
        getter group_id : String
        getter topics : Array(OffsetFetchTopicRequest)

        def initialize(@group_id : String, @topics : Array(OffsetFetchTopicRequest))
        end

        def encode(io : IO) : Nil
          Wire.write_string(io, @group_id)
          Wire.write_i32(io, @topics.size.to_i32)
          @topics.each do |t|
            Wire.write_string(io, t.name)
            Wire.write_i32(io, t.partition_indexes.size.to_i32)
            t.partition_indexes.each { |p| Wire.write_i32(io, p) }
          end
        end

        def self.decode(io : IO) : self
          group_id = Wire.read_string(io)
          t_count = Wire.read_i32(io)
          topics = Array(OffsetFetchTopicRequest).new(Math.max(t_count, 0)) do
            name = Wire.read_string(io)
            p_count = Wire.read_i32(io)
            parts = Array(Int32).new(Math.max(p_count, 0)) { Wire.read_i32(io) }
            OffsetFetchTopicRequest.new(name, parts)
          end
          new(group_id, topics)
        end
      end

      struct OffsetFetchPartitionResponse
        getter partition_index : Int32
        getter committed_offset : Int64
        getter metadata : String?
        getter error_code : Int16

        def initialize(
          @partition_index : Int32,
          @committed_offset : Int64,
          @metadata : String? = nil,
          @error_code : Int16 = ERR_NONE,
        )
        end
      end

      struct OffsetFetchTopicResponse
        getter name : String
        getter partitions : Array(OffsetFetchPartitionResponse)

        def initialize(@name : String, @partitions : Array(OffsetFetchPartitionResponse))
        end
      end

      struct OffsetFetchResponse
        getter topics : Array(OffsetFetchTopicResponse)

        def initialize(@topics : Array(OffsetFetchTopicResponse))
        end

        def encode(io : IO) : Nil
          Wire.write_i32(io, @topics.size.to_i32)
          @topics.each do |t|
            Wire.write_string(io, t.name)
            Wire.write_i32(io, t.partitions.size.to_i32)
            t.partitions.each do |p|
              Wire.write_i32(io, p.partition_index)
              Wire.write_i64(io, p.committed_offset)
              Wire.write_nullable_string(io, p.metadata)
              Wire.write_i16(io, p.error_code)
            end
          end
        end

        def self.decode(io : IO) : self
          t_count = Wire.read_i32(io)
          topics = Array(OffsetFetchTopicResponse).new(Math.max(t_count, 0)) do
            name = Wire.read_string(io)
            p_count = Wire.read_i32(io)
            parts = Array(OffsetFetchPartitionResponse).new(Math.max(p_count, 0)) do
              OffsetFetchPartitionResponse.new(
                Wire.read_i32(io),
                Wire.read_i64(io),
                Wire.read_nullable_string(io),
                Wire.read_i16(io),
              )
            end
            OffsetFetchTopicResponse.new(name, parts)
          end
          new(topics)
        end
      end

      # ------------------------------------------------------------------------
      # FindCoordinator (API Key 10, v0)
      # ------------------------------------------------------------------------

      struct FindCoordinatorRequest
        getter key : String

        def initialize(@key : String)
        end

        def encode(io : IO) : Nil
          Wire.write_string(io, @key)
        end

        def self.decode(io : IO) : self
          new(Wire.read_string(io))
        end
      end

      struct FindCoordinatorResponse
        getter error_code : Int16
        getter node_id : Int32
        getter host : String
        getter port : Int32

        def initialize(@error_code : Int16, @node_id : Int32, @host : String, @port : Int32)
        end

        def encode(io : IO) : Nil
          Wire.write_i16(io, @error_code)
          Wire.write_i32(io, @node_id)
          Wire.write_string(io, @host)
          Wire.write_i32(io, @port)
        end

        def self.decode(io : IO) : self
          new(
            Wire.read_i16(io),
            Wire.read_i32(io),
            Wire.read_string(io),
            Wire.read_i32(io),
          )
        end
      end

      # ------------------------------------------------------------------------
      # CreateTopics (API Key 19, v0)
      # ------------------------------------------------------------------------

      struct CreateTopicRequest
        getter name : String
        getter num_partitions : Int32
        getter replication_factor : Int16
        getter configs : Hash(String, String?)

        def initialize(
          @name : String,
          @num_partitions : Int32 = 1_i32,
          @replication_factor : Int16 = 1_i16,
          @configs : Hash(String, String?) = {} of String => String?,
        )
        end
      end

      struct CreateTopicsRequest
        getter topics : Array(CreateTopicRequest)
        getter timeout_ms : Int32

        def initialize(@topics : Array(CreateTopicRequest), @timeout_ms : Int32 = 5_000_i32)
        end

        def encode(io : IO) : Nil
          Wire.write_i32(io, @topics.size.to_i32)
          @topics.each do |t|
            Wire.write_string(io, t.name)
            Wire.write_i32(io, t.num_partitions)
            Wire.write_i16(io, t.replication_factor)
            Wire.write_i32(io, 0_i32) # replica_assignment (broker-assigned)
            Wire.write_i32(io, t.configs.size.to_i32)
            t.configs.each do |k, v|
              Wire.write_string(io, k)
              Wire.write_nullable_string(io, v)
            end
          end
          Wire.write_i32(io, @timeout_ms)
        end

        def self.decode(io : IO) : self
          t_count = Wire.read_i32(io)
          topics = Array(CreateTopicRequest).new(Math.max(t_count, 0)) do
            name = Wire.read_string(io)
            num_parts = Wire.read_i32(io)
            repl_factor = Wire.read_i16(io)
            assign_count = Wire.read_i32(io)
            Math.max(assign_count, 0).times do
              _part_idx = Wire.read_i32(io)
              replicas_count = Wire.read_i32(io)
              Math.max(replicas_count, 0).times { Wire.read_i32(io) }
            end
            cfg_count = Wire.read_i32(io)
            configs = Hash(String, String?).new(initial_capacity: Math.max(cfg_count, 0))
            Math.max(cfg_count, 0).times do
              k = Wire.read_string(io)
              v = Wire.read_nullable_string(io)
              configs[k] = v
            end
            CreateTopicRequest.new(name, num_parts, repl_factor, configs)
          end
          timeout_ms = Wire.read_i32(io)
          new(topics, timeout_ms)
        end
      end

      struct CreateTopicResponse
        getter name : String
        getter error_code : Int16

        def initialize(@name : String, @error_code : Int16)
        end
      end

      struct CreateTopicsResponse
        getter topics : Array(CreateTopicResponse)

        def initialize(@topics : Array(CreateTopicResponse))
        end

        def encode(io : IO) : Nil
          Wire.write_i32(io, @topics.size.to_i32)
          @topics.each do |t|
            Wire.write_string(io, t.name)
            Wire.write_i16(io, t.error_code)
          end
        end

        def self.decode(io : IO) : self
          t_count = Wire.read_i32(io)
          topics = Array(CreateTopicResponse).new(Math.max(t_count, 0)) do
            CreateTopicResponse.new(Wire.read_string(io), Wire.read_i16(io))
          end
          new(topics)
        end
      end
    end
  end
end
