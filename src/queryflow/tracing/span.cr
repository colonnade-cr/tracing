require "json"
require "random/secure"
require "sync"

module QueryFlow
  module Tracing
    # Scalar value types permitted as OpenTelemetry span attributes.
    alias AttributeValue = String | Int64 | Float64 | Bool

    # Fast thread-safe W3C Trace Context / OpenTelemetry ID generator.
    # Produces non-zero 32-hex-char `trace_id` (128-bit) and 16-hex-char `span_id` (64-bit).
    #
    # ```
    # trace_id = QueryFlow::Tracing::IdGenerator.next_trace_id # => 32 lowercase hex chars
    # span_id = QueryFlow::Tracing::IdGenerator.next_span_id   # => 16 lowercase hex chars
    # ```
    module IdGenerator
      extend self

      @@mutex = Sync::Mutex.new
      @@rng : Random::PCG32? = nil

      # Generates a non-zero 128-bit W3C trace ID formatted as 32 lowercase hex characters.
      def next_trace_id : String
        hi, lo = next_u64_pair
        lo = 1_u64 if hi == 0_u64 && lo == 0_u64
        sprintf("%016x%016x", hi, lo)
      end

      # Generates a non-zero 64-bit W3C span ID formatted as 16 lowercase hex characters.
      def next_span_id : String
        v = next_u64
        v = 1_u64 if v == 0_u64
        sprintf("%016x", v)
      end

      private def next_u64 : UInt64
        @@mutex.synchronize do
          rng = @@rng ||= seed_rng
          rng.next_u.to_u64 | (rng.next_u.to_u64 << 32)
        end
      end

      private def next_u64_pair : {UInt64, UInt64}
        @@mutex.synchronize do
          rng = @@rng ||= seed_rng
          hi = rng.next_u.to_u64 | (rng.next_u.to_u64 << 32)
          lo = rng.next_u.to_u64 | (rng.next_u.to_u64 << 32)
          {hi, lo}
        end
      end

      private def seed_rng : Random::PCG32
        bytes = Random::Secure.random_bytes(16)
        s1 = IO::ByteFormat::LittleEndian.decode(UInt64, bytes[0, 8])
        s2 = IO::ByteFormat::LittleEndian.decode(UInt64, bytes[8, 8])
        Random::PCG32.new(s1, s2)
      end
    end

    # OpenTelemetry-compatible query execution span.
    #
    # ```
    # span = QueryFlow::Tracing::TraceSpan.new(
    #   trace_id: QueryFlow::Tracing::IdGenerator.next_trace_id,
    #   span_id: QueryFlow::Tracing::IdGenerator.next_span_id,
    #   parent_span_id: nil,
    #   name: "FilterExec",
    #   operator_type: "FilterExec",
    #   partition: 0,
    #   start_time_unix_nano: 1_000_000_i64,
    #   end_time_unix_nano: 2_500_000_i64,
    # )
    # span.duration_ns # => 1_500_000
    # ```
    struct TraceSpan
      # OTLP `SpanKind::SPAN_KIND_INTERNAL` (`1`).
      SPAN_KIND_INTERNAL = 1

      # OTLP `StatusCode::STATUS_CODE_OK` (`1`).
      STATUS_CODE_OK = 1

      # OTLP `StatusCode::STATUS_CODE_ERROR` (`2`).
      STATUS_CODE_ERROR = 2

      # W3C 32-hex-character trace ID.
      getter trace_id : String

      # W3C 16-hex-character span ID.
      getter span_id : String

      # Parent span ID, or `nil` for the root query span.
      getter parent_span_id : String?

      # Display name of the span (operator type or query name).
      getter name : String

      # Short physical operator type (or `"Query"` for the root span).
      getter operator_type : String

      # Zero-based execution partition index for this span.
      getter partition : Int32

      # UTC Unix epoch start timestamp in nanoseconds.
      getter start_time_unix_nano : Int64

      # UTC Unix epoch end timestamp in nanoseconds.
      getter end_time_unix_nano : Int64

      # Structured span attributes (rows, batches, bytes, compute time, etc.).
      getter attributes : Hash(String, AttributeValue)

      # Returns `true` when the span completed without error.
      getter? status_ok : Bool

      # Error description when `#status_ok?` is `false`, or `nil` otherwise.
      getter error_message : String?

      # Creates a new `TraceSpan` representing an executed query or operator partition.
      def initialize(
        @trace_id : String,
        @span_id : String,
        @parent_span_id : String?,
        @name : String,
        @operator_type : String,
        @partition : Int32,
        @start_time_unix_nano : Int64,
        @end_time_unix_nano : Int64,
        @attributes : Hash(String, AttributeValue) = {} of String => AttributeValue,
        @status_ok : Bool = true,
        @error_message : String? = nil,
      )
      end

      # Returns elapsed span duration in nanoseconds (`end_time_unix_nano - start_time_unix_nano`),
      # clamped to a minimum of `0`.
      def duration_ns : Int64
        d = @end_time_unix_nano - @start_time_unix_nano
        d < 0_i64 ? 0_i64 : d
      end

      # Serializes this span in OTLP/JSON Span format (compatible with OpenTelemetry
      # Collector JSON receivers and downstream OTLP trace stores).
      def to_json(json : JSON::Builder) : Nil
        json.object do
          json.field "traceId", @trace_id
          json.field "spanId", @span_id
          if pid = @parent_span_id
            json.field "parentSpanId", pid
          end
          json.field "name", @name
          json.field "kind", SPAN_KIND_INTERNAL
          json.field "startTimeUnixNano", @start_time_unix_nano.to_s
          json.field "endTimeUnixNano", @end_time_unix_nano.to_s
          json.field "attributes" do
            json.array do
              write_otlp_attr(json, "queryflow.operator_type", @operator_type)
              write_otlp_attr(json, "queryflow.partition", @partition.to_i64)
              @attributes.each do |k, v|
                write_otlp_attr(json, k, v)
              end
            end
          end
          json.field "status" do
            json.object do
              json.field "code", (@status_ok ? STATUS_CODE_OK : STATUS_CODE_ERROR)
              if msg = @error_message
                json.field "message", msg
              end
            end
          end
        end
      end

      # Returns this span serialized as an OTLP/JSON string.
      def to_otlp_json : String
        to_json
      end

      # Wraps an array of spans into a complete OTLP `ExportTraceServiceRequest`
      # JSON payload (`{"resourceSpans":[...]}`).
      def self.otlp_resource_spans_json(
        spans : Array(TraceSpan),
        service_name : String = "queryflow",
      ) : String
        JSON.build do |json|
          json.object do
            json.field "resourceSpans" do
              json.array do
                json.object do
                  json.field "resource" do
                    json.object do
                      json.field "attributes" do
                        json.array do
                          json.object do
                            json.field "key", "service.name"
                            json.field "value" do
                              json.object { json.field "stringValue", service_name }
                            end
                          end
                        end
                      end
                    end
                  end
                  json.field "scopeSpans" do
                    json.array do
                      json.object do
                        json.field "scope" do
                          json.object do
                            json.field "name", "queryflow-tracing"
                            json.field "version", "0.1.0"
                          end
                        end
                        json.field "spans" do
                          json.array do
                            spans.each(&.to_json(json))
                          end
                        end
                      end
                    end
                  end
                end
              end
            end
          end
        end
      end

      private def write_otlp_attr(json : JSON::Builder, key : String, val : AttributeValue) : Nil
        json.object do
          json.field "key", key
          json.field "value" do
            json.object do
              case val
              when String  then json.field "stringValue", val
              when Int64   then json.field "intValue", val.to_s
              when Float64 then json.field "doubleValue", val
              when Bool    then json.field "boolValue", val
              end
            end
          end
        end
      end
    end

    # Pluggable span exporter interface.
    module SpanExporter
      # Exports a single completed `TraceSpan`.
      abstract def export(span : TraceSpan) : Nil

      # Exports a batch of completed `TraceSpan`s by delegating each to `#export`.
      def export_batch(spans : Array(TraceSpan)) : Nil
        spans.each { |s| export(s) }
      end

      # Flushes any buffered spans to the underlying sink.
      def flush : Nil
      end
    end

    # Thread-safe in-memory span collector for tests, profiling, and inspection.
    #
    # ```
    # exporter = QueryFlow::Tracing::InMemorySpanExporter.new
    # result = QueryFlow::Tracing::QueryProfiler.profile(session, "SELECT 1", exporter: exporter)
    # exporter.size # => >= 2
    # result.release
    # ```
    class InMemorySpanExporter
      include SpanExporter

      @mutex = Sync::Mutex.new
      @spans = [] of TraceSpan

      # Appends `span` to the in-memory collection.
      def export(span : TraceSpan) : Nil
        @mutex.synchronize { @spans << span }
      end

      # Returns a snapshot copy of all collected `TraceSpan`s.
      def spans : Array(TraceSpan)
        @mutex.synchronize { @spans.dup }
      end

      # Returns the number of spans currently collected.
      def size : Int32
        @mutex.synchronize { @spans.size }
      end

      # Removes all collected spans from memory.
      def clear : Nil
        @mutex.synchronize { @spans.clear }
      end

      # Serializes all collected spans as an OTLP `ExportTraceServiceRequest` JSON string.
      def to_otlp_json(service_name : String = "queryflow") : String
        TraceSpan.otlp_resource_spans_json(spans, service_name: service_name)
      end
    end

    # Thread-safe JSON Lines exporter writing one OTLP-compatible span JSON
    # object per line to any `IO`.
    #
    # ```
    # io = IO::Memory.new
    # exporter = QueryFlow::Tracing::JsonlSpanExporter.new(io, auto_flush: true)
    # ```
    class JsonlSpanExporter
      include SpanExporter

      @io : IO
      @mutex = Sync::Mutex.new
      @auto_flush : Bool

      # Creates a JSONL exporter targeting `io`; when `auto_flush` is `true`, flushes after every span.
      def initialize(@io : IO, @auto_flush : Bool = false)
      end

      # Serializes `span` as OTLP JSON and writes a single newline-terminated line to `@io`.
      def export(span : TraceSpan) : Nil
        line = span.to_json
        @mutex.synchronize do
          @io << line << '\n'
          @io.flush if @auto_flush
        end
      end

      # Flushes the underlying `IO`.
      def flush : Nil
        @mutex.synchronize { @io.flush }
      end
    end

    # Callback-based exporter making it trivial to stream spans directly into
    # external sinks or downstream trace stores.
    #
    # ```
    # exporter = QueryFlow::Tracing::CallbackSpanExporter.new do |span|
    #   puts "#{span.name}: #{span.duration_ns}ns"
    # end
    # ```
    class CallbackSpanExporter
      include SpanExporter

      @callback : Proc(TraceSpan, Nil)
      @mutex = Sync::Mutex.new
      @synchronized : Bool

      # Creates a callback exporter invoking `block` for each exported span.
      # When `synchronized` is `true` (default), invocations are serialized with a mutex.
      def initialize(@synchronized : Bool = true, &block : TraceSpan -> Nil)
        @callback = block
      end

      # Invokes the registered callback with `span`.
      def export(span : TraceSpan) : Nil
        if @synchronized
          @mutex.synchronize { @callback.call(span) }
        else
          @callback.call(span)
        end
      end
    end
  end
end
