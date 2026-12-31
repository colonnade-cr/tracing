require "json"
require "./metrics"
require "./span"
require "./instrumented_exec"

module QueryFlow
  module Tracing
    # Captured execution profile tree for a traced query plan, supporting
    # `EXPLAIN ANALYZE`, Graphviz DOT, Mermaid, Chrome Trace JSON (Perfetto),
    # and Brendan Gregg Folded Flamegraph export formats.
    #
    # ```
    # result = QueryFlow::Tracing::QueryProfiler.profile(session, "SELECT 1 AS x")
    # puts result.profile.explain_analyze
    # puts result.profile.to_dot
    # puts result.profile.to_mermaid
    # puts result.profile.to_chrome_trace_json
    # puts result.profile.to_folded_flamegraph
    # result.release
    # ```
    class PlanProfile
      # W3C 32-hex-character trace ID shared across all spans in this query profile.
      getter trace_id : String

      # Human-readable query name or SQL string associated with this profile.
      getter query_name : String

      # Root node of the instrumented physical operator profile tree.
      getter root : OperatorProfileNode

      # All `TraceSpan`s emitted during execution (root query span plus per-partition operator spans).
      getter spans : Array(TraceSpan)

      # Total end-to-end wall-clock execution duration of the query in nanoseconds.
      getter total_wall_time_ns : Int64

      # UTC Unix timestamp in nanoseconds when the traced query started.
      getter trace_start_unix_nano : Int64

      # Creates a `PlanProfile` from the captured root operator tree, spans, and wall-clock timings.
      def initialize(
        @trace_id : String,
        @query_name : String,
        @root : OperatorProfileNode,
        @spans : Array(TraceSpan),
        @total_wall_time_ns : Int64,
        @trace_start_unix_nano : Int64 = 0_i64,
      )
      end

      # Returns all `OperatorProfileNode`s in the profile tree flattened in pre-order.
      def all_nodes : Array(OperatorProfileNode)
        @root.flatten
      end

      # Sum of exclusive (self) compute nanoseconds across all operators (or
      # root inclusive compute if higher) used as the 100% denominator for shares.
      def total_compute_ns : Int64
        sum_self = 0_i64
        all_nodes.each { |n| sum_self += n.self_compute_ns }
        root_inc = @root.inclusive_compute_ns
        Math.max(sum_self, root_inc)
      end

      # Indented `EXPLAIN ANALYZE` tree showing operator name, rows, batches,
      # bytes, elapsed compute ms, % of total compute, and rows/sec.
      def explain_analyze : String
        denom = Math.max(1_i64, total_compute_ns)
        String.build do |io|
          write_explain_node(io, @root, 0, denom)
        end
      end

      # Graphviz DOT digraph colored by operator compute share.
      def to_dot : String
        denom = Math.max(1_i64, total_compute_ns)
        String.build do |io|
          io << "digraph queryflow_plan {\n"
          io << "  rankdir=TB;\n"
          io << "  node [shape=box, style=\"rounded,filled\", fontname=\"Helvetica\", fontsize=10];\n"
          write_dot_node(io, @root, denom)
          io << "}\n"
        end
      end

      # Mermaid `flowchart TD` diagram annotated with operator metrics.
      def to_mermaid : String
        denom = Math.max(1_i64, total_compute_ns)
        String.build do |io|
          io << "flowchart TD\n"
          write_mermaid_node(io, @root, denom)
        end
      end

      # Perfetto / `chrome://tracing` JSON Trace Event Format (`{"traceEvents":[...]}`).
      def to_chrome_trace_json : String
        origin_ns = if @trace_start_unix_nano > 0_i64
                      @trace_start_unix_nano
                    elsif !@spans.empty?
                      @spans.min_of(&.start_time_unix_nano)
                    else
                      0_i64
                    end

        JSON.build do |json|
          json.object do
            json.field "traceEvents" do
              json.array do
                @spans.each do |span|
                  ts_us = Math.max(0_i64, (span.start_time_unix_nano - origin_ns) // 1_000_i64)
                  dur_us = Math.max(1_i64, span.duration_ns // 1_000_i64)
                  json.object do
                    json.field "name", span.name
                    json.field "cat", "queryflow.operator"
                    json.field "ph", "X"
                    json.field "ts", ts_us
                    json.field "dur", dur_us
                    json.field "pid", 1
                    json.field "tid", span.partition + 1
                    json.field "args" do
                      json.object do
                        json.field "trace_id", span.trace_id
                        json.field "span_id", span.span_id
                        if pid = span.parent_span_id
                          json.field "parent_span_id", pid
                        end
                        json.field "operator_type", span.operator_type
                        json.field "partition", span.partition
                        json.field "status_ok", span.status_ok?
                        if err = span.error_message
                          json.field "error_message", err
                        end
                        span.attributes.each do |k, v|
                          case v
                          when String  then json.field k, v
                          when Int64   then json.field k, v
                          when Float64 then json.field k, v
                          when Bool    then json.field k, v
                          end
                        end
                      end
                    end
                  end
                end
              end
            end
            json.field "displayTimeUnit", "ms"
          end
        end
      end

      # Brendan Gregg collapsed stacks format (`Root;SortExec;HashAggregateExec;ScanExec 1420`)
      # with microsecond weights, directly consumable by `flamegraph.pl` and `speedscope`.
      def to_folded_flamegraph : String
        lines = [] of String
        stack = ["Root"]
        collect_folded(@root, stack, lines)
        lines.join('\n') + (lines.empty? ? "" : "\n")
      end

      private def write_explain_node(
        io : IO,
        node : OperatorProfileNode,
        indent : Int32,
        denom_ns : Int64,
      ) : Nil
        indent.times { io << "  " }
        m = node.metrics
        compute_ns = m.elapsed_compute_ns
        pct = (node.self_compute_ns.to_f64 / denom_ns.to_f64 * 100.0).clamp(0.0, 100.0)
        io << node.name
        io << " [rows=" << m.output_rows
        io << ", batches=" << m.output_batches
        io << ", bytes=" << Tracing.format_bytes(m.output_bytes)
        io << ", compute=" << Tracing.format_duration_ms(compute_ns)
        io << sprintf(" (%.1f%%)", pct)
        io << ", " << Tracing.format_rows_per_sec(m.output_rows, compute_ns)
        if m.partitions_executed > 1
          io << ", partitions=" << m.partitions_executed
        end
        if m.spill_bytes > 0_i64
          io << ", spill=" << Tracing.format_bytes(m.spill_bytes)
        end
        io << "]\n"

        node.children.each do |child|
          write_explain_node(io, child, indent + 1, denom_ns)
        end
      end

      private def write_dot_node(
        io : IO,
        node : OperatorProfileNode,
        denom_ns : Int64,
      ) : Nil
        m = node.metrics
        pct = (node.self_compute_ns.to_f64 / denom_ns.to_f64 * 100.0).clamp(0.0, 100.0)
        fill = heat_color(pct)
        label = String.build do |lb|
          lb << escape_dot(node.operator_type)
          lb << "\\nrows=" << m.output_rows << " batches=" << m.output_batches
          lb << "\\n" << Tracing.format_bytes(m.output_bytes) << " | " << Tracing.format_duration_ms(m.elapsed_compute_ns)
          lb << sprintf(" (%.1f%%)", pct)
        end
        io << "  n" << node.id << " [label=\"" << label << "\", fillcolor=\"" << fill << "\"];\n"

        node.children.each do |child|
          write_dot_node(io, child, denom_ns)
          io << "  n" << node.id << " -> n" << child.id << ";\n"
        end
      end

      private def write_mermaid_node(
        io : IO,
        node : OperatorProfileNode,
        denom_ns : Int64,
      ) : Nil
        m = node.metrics
        pct = (node.self_compute_ns.to_f64 / denom_ns.to_f64 * 100.0).clamp(0.0, 100.0)
        label = String.build do |lb|
          lb << escape_mermaid(node.operator_type)
          lb << "<br/>rows=" << m.output_rows << ", batches=" << m.output_batches
          lb << "<br/>" << Tracing.format_duration_ms(m.elapsed_compute_ns)
          lb << sprintf(" (%.1f%%)", pct)
        end
        io << "  N" << node.id << "[\"" << label << "\"]\n"

        node.children.each do |child|
          write_mermaid_node(io, child, denom_ns)
          io << "  N" << node.id << " --> N" << child.id << "\n"
        end
      end

      private def collect_folded(
        node : OperatorProfileNode,
        stack : Array(String),
        lines : Array(String),
      ) : Nil
        frame = node.operator_type.gsub(';', '_')
        stack.push(frame)
        self_us = node.self_compute_ns // 1_000_i64
        # Ensure executed operators with sub-microsecond self time still appear with weight >= 1
        weight = if self_us > 0_i64
                   self_us
                 elsif node.metrics.partitions_executed > 0
                   1_i64
                 else
                   0_i64
                 end
        if weight > 0_i64
          lines << "#{stack.join(';')} #{weight}"
        end
        node.children.each { |c| collect_folded(c, stack, lines) }
        stack.pop
      end

      private def heat_color(pct : Float64) : String
        if pct >= 60.0
          "#ff9e9e"
        elsif pct >= 30.0
          "#ffd180"
        elsif pct >= 10.0
          "#fff59d"
        else
          "#cfe8fc"
        end
      end

      private def escape_dot(s : String) : String
        s.gsub('\\', "\\\\").gsub('"', "\\\"")
      end

      private def escape_mermaid(s : String) : String
        s.gsub('"', "'").gsub('[', "(").gsub(']', ")")
      end
    end
  end
end
