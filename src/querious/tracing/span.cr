require "json"
require "random/secure"
require "sync"

module Querious
  module Tracing
    alias AttributeValue = String | Int64 | Float64 | Bool

    # Fast thread-safe W3C Trace Context / OpenTelemetry ID generator.
    # Produces non-zero 32-hex-char `trace_id` (128-bit) and 16-hex-char `span_id` (64-bit).
    module IdGenerator
      extend self

      @@mutex = Sync::Mutex.new
      @@rng : Random::PCG32? = nil

      def next_trace_id : String
        hi, lo = next_u64_pair
        lo = 1_u64 if hi == 0_u64 && lo == 0_u64
        sprintf("%016x%016x", hi, lo)
      end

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
    struct TraceSpan
      # OTLP SpanKind::SPAN_KIND_INTERNAL = 1
      SPAN_KIND_INTERNAL = 1
      # OTLP StatusCode: UNSET=0, OK=1, ERROR=2
      STATUS_CODE_OK    = 1
      STATUS_CODE_ERROR = 2

      getter trace_id : String
      getter span_id : String
      getter parent_span_id : String?
      getter name : String
      getter operator_type : String
      getter partition : Int32
      getter start_time_unix_nano : Int64
      getter end_time_unix_nano : Int64
      getter attributes : Hash(String, AttributeValue)
      getter? status_ok : Bool
      getter error_message : String?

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
              write_otlp_attr(json, "querious.operator_type", @operator_type)
              write_otlp_attr(json, "querious.partition", @partition.to_i64)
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

      def to_otlp_json : String
        to_json
      end

      # Wraps an array of spans into a complete OTLP `ExportTraceServiceRequest`
      # JSON payload (`{"resourceSpans":[...]}`).
      def self.otlp_resource_spans_json(
        spans : Array(TraceSpan),
        service_name : String = "querious",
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
                            json.field "name", "querious-tracing"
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
      abstract def export(span : TraceSpan) : Nil

      def export_batch(spans : Array(TraceSpan)) : Nil
        spans.each { |s| export(s) }
      end

      def flush : Nil
      end
    end

    # Thread-safe in-memory span collector for tests, profiling, and inspection.
    class InMemorySpanExporter
      include SpanExporter

      @mutex = Sync::Mutex.new
      @spans = [] of TraceSpan

      def export(span : TraceSpan) : Nil
        @mutex.synchronize { @spans << span }
      end

      def spans : Array(TraceSpan)
        @mutex.synchronize { @spans.dup }
      end

      def size : Int32
        @mutex.synchronize { @spans.size }
      end

      def clear : Nil
        @mutex.synchronize { @spans.clear }
      end

      def to_otlp_json(service_name : String = "querious") : String
        TraceSpan.otlp_resource_spans_json(spans, service_name: service_name)
      end
    end

    # Thread-safe JSON Lines exporter writing one OTLP-compatible span JSON
    # object per line to any `IO`.
    class JsonlSpanExporter
      include SpanExporter

      @io : IO
      @mutex = Sync::Mutex.new
      @auto_flush : Bool

      def initialize(@io : IO, @auto_flush : Bool = false)
      end

      def export(span : TraceSpan) : Nil
        line = span.to_json
        @mutex.synchronize do
          @io << line << '\n'
          @io.flush if @auto_flush
        end
      end

      def flush : Nil
        @mutex.synchronize { @io.flush }
      end
    end

    # Callback-based exporter making it trivial to stream spans directly into
    # external sinks or downstream trace stores.
    #
    # ```
    # exporter = Querious::Tracing::CallbackSpanExporter.new do |span|
    #   puts "#{span.name}: #{span.duration_ns}ns"
    # end
    # ```
    class CallbackSpanExporter
      include SpanExporter

      @callback : Proc(TraceSpan, Nil)
      @mutex = Sync::Mutex.new
      @synchronized : Bool

      def initialize(@synchronized : Bool = true, &block : TraceSpan -> Nil)
        @callback = block
      end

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
