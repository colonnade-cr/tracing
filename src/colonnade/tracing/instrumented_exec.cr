require "sync"
require "colonnade-common"
require "colonnade-engine"
require "./metrics"
require "./span"

module Colonnade
  module Tracing
    # Tree node capturing an instrumented operator's identity, span linkage,
    # live `OperatorMetrics`, and child operator nodes.
    class OperatorProfileNode
      # Unique monotonically assigned node ID within the enclosing `TraceContext`.
      getter id : Int32

      # First-line descriptive label of the physical operator (from `ExecutionPlan#describe`).
      getter name : String

      # Short unqualified Crystal class name of the physical operator (e.g., `"FilterExec"`).
      getter operator_type : String

      # Canonical 16-hex-character span ID for this operator (claimed by partition 0).
      getter span_id : String

      # Span ID of the parent operator (or root query span), if any.
      getter parent_span_id : String?

      # Aggregated thread-safe execution metrics across all partitions of this operator.
      getter metrics : OperatorMetrics

      # Direct child `OperatorProfileNode`s feeding input into this operator.
      getter children : Array(OperatorProfileNode)

      # Creates a new `OperatorProfileNode` with its identity, span linkage, metrics, and children.
      def initialize(
        @id : Int32,
        @name : String,
        @operator_type : String,
        @span_id : String,
        @parent_span_id : String?,
        @metrics : OperatorMetrics = OperatorMetrics.new,
        @children : Array(OperatorProfileNode) = [] of OperatorProfileNode,
      )
      end

      # Inclusive compute time across all partitions of this operator.
      def inclusive_compute_ns : Int64
        @metrics.elapsed_compute_ns
      end

      # Exclusive (self) compute time after subtracting direct children's inclusive compute time.
      def self_compute_ns : Int64
        child_sum = 0_i64
        @children.each { |c| child_sum += c.inclusive_compute_ns }
        diff = inclusive_compute_ns - child_sum
        diff > 0_i64 ? diff : 0_i64
      end

      # Flattens this subtree in pre-order.
      def flatten(acc : Array(OperatorProfileNode) = [] of OperatorProfileNode) : Array(OperatorProfileNode)
        acc << self
        @children.each { |c| c.flatten(acc) }
        acc
      end
    end

    # Shared per-query tracing context holding the W3C `trace_id`, root query
    # `span_id`, optional `SpanExporter`, collected `TraceSpan`s, and root
    # `OperatorProfileNode`. Thread-safe across parallel partitions.
    #
    # ```
    # exporter = Colonnade::Tracing::InMemorySpanExporter.new
    # ctx = Colonnade::Tracing::TraceContext.new(query_name: "SELECT 1", exporter: exporter)
    # ctx.finish_root_span(status_ok: true, output_rows: 1_i64)
    # exporter.size # => 1
    # ```
    class TraceContext
      # W3C 32-hex-character trace ID shared by all spans emitted under this context.
      getter trace_id : String

      # 16-hex-character span ID of the root query span.
      getter root_span_id : String

      # Human-readable label or SQL text for the traced query.
      getter query_name : String

      # Optional `SpanExporter` receiving each emitted span in real time.
      getter exporter : SpanExporter?

      # UTC Unix epoch start timestamp in nanoseconds.
      getter start_time_unix_nano : Int64

      # Monotonic `Time::Instant` captured when this trace context was created.
      getter start_instant : Time::Instant

      # Root `OperatorProfileNode` populated when an `ExecutionPlan` tree is instrumented.
      property root_node : OperatorProfileNode?

      @mutex = Sync::Mutex.new
      @spans = [] of TraceSpan
      @next_node_id = Atomic(Int32).new(0)
      @root_finished = Atomic(Bool).new(false)
      @end_time_unix_nano : Int64? = nil

      # Creates a new `TraceContext`, generating fresh W3C `trace_id` and `root_span_id`
      # values unless explicitly provided.
      def initialize(
        @query_name : String = "query",
        @exporter : SpanExporter? = nil,
        @trace_id : String = IdGenerator.next_trace_id,
        @root_span_id : String = IdGenerator.next_span_id,
      )
        @start_time_unix_nano = Time.utc.to_unix_ns.to_i64
        @start_instant = Time.instant
      end

      # Atomically allocates and returns the next unique operator profile node ID.
      def next_node_id : Int32
        @next_node_id.add(1)
      end

      # Records `span` in this context and forwards it to the configured `exporter`, if any.
      def emit_span(span : TraceSpan) : Nil
        @mutex.synchronize { @spans << span }
        @exporter.try(&.export(span))
      end

      # Returns a snapshot copy of all `TraceSpan`s emitted so far.
      def spans : Array(TraceSpan)
        @mutex.synchronize { @spans.dup }
      end

      # Returns elapsed wall-clock time in nanoseconds since context creation
      # (frozen once `#finish_root_span` is called).
      def wall_time_ns : Int64
        if end_ns = @mutex.synchronize { @end_time_unix_nano }
          d = end_ns - @start_time_unix_nano
          d > 0_i64 ? d : 0_i64
        else
          Tracing.elapsed_ns(@start_instant)
        end
      end

      # Emits the root query span exactly once (parent_span_id = nil).
      def finish_root_span(
        status_ok : Bool = true,
        error_message : String? = nil,
        output_rows : Int64 = 0_i64,
        output_batches : Int64 = 0_i64,
        output_bytes : Int64 = 0_i64,
      ) : TraceSpan?
        return nil if @root_finished.swap(true)

        elapsed = Tracing.elapsed_ns(@start_instant)
        end_ns = @start_time_unix_nano + elapsed
        @mutex.synchronize { @end_time_unix_nano = end_ns }

        attrs = {
          "colonnade.query"          => @query_name.as(AttributeValue),
          "colonnade.output_rows"    => output_rows.as(AttributeValue),
          "colonnade.output_batches" => output_batches.as(AttributeValue),
          "colonnade.output_bytes"   => output_bytes.as(AttributeValue),
          "colonnade.wall_time_ns"   => elapsed.as(AttributeValue),
        }

        span = TraceSpan.new(
          trace_id: @trace_id,
          span_id: @root_span_id,
          parent_span_id: nil,
          name: @query_name,
          operator_type: "Query",
          partition: 0,
          start_time_unix_nano: @start_time_unix_nano,
          end_time_unix_nano: end_ns,
          attributes: attrs,
          status_ok: status_ok,
          error_message: error_message,
        )
        emit_span(span)
        span
      end

      # Builds a `PlanProfile` from the instrumented `root_node` and collected spans.
      # Raises `ExecutionError` if no root operator has been attached yet.
      def build_profile : PlanProfile
        root = @root_node || raise ExecutionError.new("TraceContext has no instrumented root operator")
        PlanProfile.new(
          trace_id: @trace_id,
          query_name: @query_name,
          root: root,
          spans: spans,
          total_wall_time_ns: wall_time_ns,
          trace_start_unix_nano: @start_time_unix_nano,
        )
      end
    end

    # Transparent `ExecutionPlan` instrumentation wrapper.
    #
    # Preserves all physical plan properties (`schema`, `boundedness`,
    # `output_partitioning`, `output_ordering`, `required_input_distribution`,
    # `required_input_ordering`, `children`, `with_new_children`) while measuring
    # per-pull compute time, first-batch latency, rows/batches/bytes, spill bytes,
    # and emitting OpenTelemetry-compatible `TraceSpan`s per operator partition.
    #
    # ```
    # ctx = Colonnade::Tracing::TraceContext.new(query_name: "scan")
    # instrumented = Colonnade::Tracing::TracingPhysicalOptimizerRule.instrument(plan, ctx)
    # instrumented.metrics.output_rows
    # ```
    class InstrumentedExec < ExecutionPlan
      # Wrapped underlying physical `ExecutionPlan`.
      getter inner : ExecutionPlan

      # Profile tree node collecting metrics and span linkage for `inner`.
      getter profile_node : OperatorProfileNode

      # Shared per-query `TraceContext` receiving spans emitted by this operator.
      getter trace_context : TraceContext

      @primary_span_claimed = Atomic(Bool).new(false)

      # Wraps `inner` with metric collection and span emission bound to `profile_node`
      # and `trace_context`.
      def initialize(
        @inner : ExecutionPlan,
        @profile_node : OperatorProfileNode,
        @trace_context : TraceContext,
      )
      end

      # Returns the live `OperatorMetrics` for this instrumented operator.
      def metrics : OperatorMetrics
        @profile_node.metrics
      end

      # Returns the short operator class name (e.g., `"HashAggregateExec"`).
      def operator_type : String
        @profile_node.operator_type
      end

      # Delegates output `Arrow::Schema` to the wrapped plan.
      def schema : Arrow::Schema
        @inner.schema
      end

      # Delegates stream `Boundedness` to the wrapped plan.
      def boundedness : Boundedness
        @inner.boundedness
      end

      # Returns `true` if the wrapped plan produces an unbounded stream.
      def unbounded? : Bool
        @inner.boundedness.unbounded?
      end

      # Delegates `output_partitioning` to the wrapped plan.
      def output_partitioning : Partitioning
        @inner.output_partitioning
      end

      # Delegates `output_ordering` to the wrapped plan.
      def output_ordering : Array(Physical::PhysicalSortExpr)?
        @inner.output_ordering
      end

      # Delegates `required_input_distribution` to the wrapped plan.
      def required_input_distribution : Array(Distribution)
        @inner.required_input_distribution
      end

      # Delegates `required_input_ordering` to the wrapped plan.
      def required_input_ordering : Array(Array(Physical::PhysicalSortExpr)?)
        @inner.required_input_ordering
      end

      # Delegates `TableStatistics` to the wrapped plan.
      def statistics : TableStatistics?
        @inner.statistics
      end

      # Delegates estimated output row count to the wrapped plan.
      def estimated_row_count : Int64?
        @inner.estimated_row_count
      end

      # Propagates `target_partitions` to the wrapped plan while keeping instrumentation intact.
      def with_target_partitions(target_partitions : Int32) : ExecutionPlan
        updated = @inner.with_target_partitions(target_partitions)
        return self if updated.same?(@inner)
        InstrumentedExec.new(updated, @profile_node, @trace_context)
      end

      # Propagates `soft_limit_hint` to the wrapped plan while keeping instrumentation intact.
      def with_soft_limit_hint(limit : Int64) : ExecutionPlan
        updated = @inner.with_soft_limit_hint(limit)
        return self if updated.same?(@inner)
        InstrumentedExec.new(updated, @profile_node, @trace_context)
      end

      # Returns the direct child plans of the wrapped operator.
      def children : Array(ExecutionPlan)
        @inner.children
      end

      # Rebuilds the wrapped operator with `children` and updates `profile_node`'s child links.
      def with_new_children(children : Array(ExecutionPlan)) : ExecutionPlan
        return self if children.empty? && @inner.children.empty?
        updated_inner = @inner.with_new_children(children)
        child_nodes = [] of OperatorProfileNode
        children.each do |c|
          if c.is_a?(InstrumentedExec)
            child_nodes << c.profile_node
          end
        end
        updated_node = OperatorProfileNode.new(
          id: @profile_node.id,
          name: @profile_node.name,
          operator_type: @profile_node.operator_type,
          span_id: @profile_node.span_id,
          parent_span_id: @profile_node.parent_span_id,
          metrics: @profile_node.metrics,
          children: child_nodes,
        )
        InstrumentedExec.new(updated_inner, updated_node, @trace_context)
      end

      # Executes `partition` of the wrapped plan, returning an instrumented `RecordBatchStream`
      # that tracks compute time, rows, bytes, spill bytes, and emits a `TraceSpan` on completion.
      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        pm = @profile_node.metrics.register_partition(partition)
        # Partition 0 claims the node's canonical span_id so child operators'
        # parent_span_id always resolves to an emitted span; additional partitions
        # receive fresh unique span_ids linked to the same parent_span_id.
        span_id = if partition == 0 && !@primary_span_claimed.swap(true)
                    @profile_node.span_id
                  else
                    IdGenerator.next_span_id
                  end

        start_instant = Time.instant
        start_unix_ns = @trace_context.start_time_unix_nano + Tracing.elapsed_ns(@trace_context.start_instant)

        begin
          inner_stream = @inner.execute(partition, context)
        rescue ex
          wall_ns = Tracing.elapsed_ns(start_instant)
          @profile_node.metrics.record_wall_time_ns(wall_ns, pm)
          emit_error_span(span_id, partition, start_unix_ns, start_unix_ns + wall_ns, wall_ns, ex)
          raise ex
        end

        InstrumentedStream.new(
          inner_stream,
          @profile_node,
          pm,
          @trace_context,
          span_id,
          partition,
          start_instant,
          start_unix_ns,
          context.disk_manager,
        )
      end

      # Delegates physical plan formatting to the wrapped plan.
      def describe(io : IO, indent : Int32 = 0) : Nil
        @inner.describe(io, indent)
      end

      # Extracts the unqualified short class name of `plan` (e.g., `"SortExec"`).
      def self.short_operator_type(plan : ExecutionPlan) : String
        full = plan.class.name
        if idx = full.rindex("::")
          full[(idx + 2)..]
        else
          full
        end
      end

      # Returns the first non-empty line produced by `plan.describe`, falling back to
      # `.short_operator_type(plan)`.
      def self.first_describe_line(plan : ExecutionPlan) : String
        raw = String.build { |io| plan.describe(io, 0) }
        raw.each_line do |line|
          stripped = line.strip
          return stripped unless stripped.empty?
        end
        short_operator_type(plan)
      end

      private def emit_error_span(
        span_id : String,
        partition : Int32,
        start_unix_ns : Int64,
        end_unix_ns : Int64,
        wall_ns : Int64,
        ex : Exception,
      ) : Nil
        attrs = {
          "colonnade.operator_name"      => @profile_node.name.as(AttributeValue),
          "colonnade.output_rows"        => 0_i64.as(AttributeValue),
          "colonnade.output_batches"     => 0_i64.as(AttributeValue),
          "colonnade.output_bytes"       => 0_i64.as(AttributeValue),
          "colonnade.elapsed_compute_ns" => wall_ns.as(AttributeValue),
          "colonnade.wall_time_ns"       => wall_ns.as(AttributeValue),
        }
        @trace_context.emit_span(
          TraceSpan.new(
            trace_id: @trace_context.trace_id,
            span_id: span_id,
            parent_span_id: @profile_node.parent_span_id,
            name: @profile_node.operator_type,
            operator_type: @profile_node.operator_type,
            partition: partition,
            start_time_unix_nano: start_unix_ns,
            end_time_unix_nano: end_unix_ns,
            attributes: attrs,
            status_ok: false,
            error_message: ex.message || ex.class.name,
          )
        )
      end

      private class InstrumentedStream < RecordBatchStream
        @inner : RecordBatchStream
        @node : OperatorProfileNode
        @part_metrics : PartitionMetrics
        @trace_context : TraceContext
        @span_id : String
        @partition : Int32
        @start_instant : Time::Instant
        @start_unix_ns : Int64
        @disk_manager : DiskManager?
        @finished = Atomic(Bool).new(false)

        def initialize(
          @inner : RecordBatchStream,
          @node : OperatorProfileNode,
          @part_metrics : PartitionMetrics,
          @trace_context : TraceContext,
          @span_id : String,
          @partition : Int32,
          @start_instant : Time::Instant,
          @start_unix_ns : Int64,
          @disk_manager : DiskManager?,
        )
        end

        def schema : Arrow::Schema
          @inner.schema
        end

        def next_message : StreamMessage
          t0 = Time.instant
          spill_before = @disk_manager.try(&.spilled_bytes) || 0_i64
          begin
            msg = @inner.next_message
            dt = Tracing.elapsed_ns(t0)
            @node.metrics.add_elapsed_compute_ns(dt, @part_metrics)

            if dm = @disk_manager
              delta = dm.spilled_bytes - spill_before
              @node.metrics.add_spill_bytes(delta, @part_metrics) if delta > 0_i64
            end

            case msg
            when Arrow::RecordBatch
              rows = msg.row_count.to_i64
              bytes = ColumnarSpillCodec.estimate_batch_bytes(msg)
              since_start = Tracing.elapsed_ns(@start_instant)
              @node.metrics.record_batch(rows, bytes, since_start, @part_metrics)
            when EndOfStream
              finish_once!(status_ok: true, error_message: nil, early_close: false)
            when StreamError
              err = msg.exception
              finish_once!(status_ok: false, error_message: err.message || err.class.name, early_close: false)
            end

            msg
          rescue ex
            dt = Tracing.elapsed_ns(t0)
            @node.metrics.add_elapsed_compute_ns(dt, @part_metrics)
            finish_once!(status_ok: false, error_message: ex.message || ex.class.name, early_close: false)
            raise ex
          end
        end

        def close : Nil
          begin
            @inner.close
          ensure
            finish_once!(status_ok: true, error_message: nil, early_close: true)
          end
        end

        private def finish_once!(status_ok : Bool, error_message : String?, early_close : Bool) : Nil
          return if @finished.swap(true)

          wall_ns = Tracing.elapsed_ns(@start_instant)
          @node.metrics.record_wall_time_ns(wall_ns, @part_metrics)
          end_unix_ns = @start_unix_ns + wall_ns

          attrs = {
            "colonnade.operator_name"      => @node.name.as(AttributeValue),
            "colonnade.output_rows"        => @part_metrics.output_rows.as(AttributeValue),
            "colonnade.output_batches"     => @part_metrics.output_batches.as(AttributeValue),
            "colonnade.output_bytes"       => @part_metrics.output_bytes.as(AttributeValue),
            "colonnade.elapsed_compute_ns" => @part_metrics.elapsed_compute_ns.as(AttributeValue),
            "colonnade.wall_time_ns"       => wall_ns.as(AttributeValue),
            "colonnade.first_batch_ns"     => @part_metrics.first_batch_ns.as(AttributeValue),
            "colonnade.spill_bytes"        => @part_metrics.spill_bytes.as(AttributeValue),
          }
          if early_close
            attrs["colonnade.early_close"] = true.as(AttributeValue)
          end

          @trace_context.emit_span(
            TraceSpan.new(
              trace_id: @trace_context.trace_id,
              span_id: @span_id,
              parent_span_id: @node.parent_span_id,
              name: @node.operator_type,
              operator_type: @node.operator_type,
              partition: @partition,
              start_time_unix_nano: @start_unix_ns,
              end_time_unix_nano: end_unix_ns,
              attributes: attrs,
              status_ok: status_ok,
              error_message: error_message,
            )
          )
        end
      end
    end
  end
end
