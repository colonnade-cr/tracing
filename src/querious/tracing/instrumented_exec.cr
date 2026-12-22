require "sync"
require "querious-common"
require "querious-engine"
require "./metrics"
require "./span"

module Querious
  module Tracing
    # Tree node capturing an instrumented operator's identity, span linkage,
    # live `OperatorMetrics`, and child operator nodes.
    class OperatorProfileNode
      getter id : Int32
      getter name : String
      getter operator_type : String
      getter span_id : String
      getter parent_span_id : String?
      getter metrics : OperatorMetrics
      getter children : Array(OperatorProfileNode)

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
    class TraceContext
      getter trace_id : String
      getter root_span_id : String
      getter query_name : String
      getter exporter : SpanExporter?
      getter start_time_unix_nano : Int64
      getter start_instant : Time::Instant
      property root_node : OperatorProfileNode?

      @mutex = Sync::Mutex.new
      @spans = [] of TraceSpan
      @next_node_id = Atomic(Int32).new(0)
      @root_finished = Atomic(Bool).new(false)
      @end_time_unix_nano : Int64? = nil

      def initialize(
        @query_name : String = "query",
        @exporter : SpanExporter? = nil,
        @trace_id : String = IdGenerator.next_trace_id,
        @root_span_id : String = IdGenerator.next_span_id,
      )
        @start_time_unix_nano = Time.utc.to_unix_ns.to_i64
        @start_instant = Time.instant
      end

      def next_node_id : Int32
        @next_node_id.add(1)
      end

      def emit_span(span : TraceSpan) : Nil
        @mutex.synchronize { @spans << span }
        @exporter.try(&.export(span))
      end

      def spans : Array(TraceSpan)
        @mutex.synchronize { @spans.dup }
      end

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
          "querious.query"          => @query_name.as(AttributeValue),
          "querious.output_rows"    => output_rows.as(AttributeValue),
          "querious.output_batches" => output_batches.as(AttributeValue),
          "querious.output_bytes"   => output_bytes.as(AttributeValue),
          "querious.wall_time_ns"   => elapsed.as(AttributeValue),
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
    class InstrumentedExec < ExecutionPlan
      getter inner : ExecutionPlan
      getter profile_node : OperatorProfileNode
      getter trace_context : TraceContext

      @primary_span_claimed = Atomic(Bool).new(false)

      def initialize(
        @inner : ExecutionPlan,
        @profile_node : OperatorProfileNode,
        @trace_context : TraceContext,
      )
      end

      def metrics : OperatorMetrics
        @profile_node.metrics
      end

      def operator_type : String
        @profile_node.operator_type
      end

      def schema : Arrow::Schema
        @inner.schema
      end

      def boundedness : Boundedness
        @inner.boundedness
      end

      def unbounded? : Bool
        @inner.boundedness.unbounded?
      end

      def output_partitioning : Partitioning
        @inner.output_partitioning
      end

      def output_ordering : Array(Physical::PhysicalSortExpr)?
        @inner.output_ordering
      end

      def required_input_distribution : Array(Distribution)
        @inner.required_input_distribution
      end

      def required_input_ordering : Array(Array(Physical::PhysicalSortExpr)?)
        @inner.required_input_ordering
      end

      def statistics : TableStatistics?
        @inner.statistics
      end

      def estimated_row_count : Int64?
        @inner.estimated_row_count
      end

      def with_target_partitions(target_partitions : Int32) : ExecutionPlan
        updated = @inner.with_target_partitions(target_partitions)
        return self if updated.same?(@inner)
        InstrumentedExec.new(updated, @profile_node, @trace_context)
      end

      def with_soft_limit_hint(limit : Int64) : ExecutionPlan
        updated = @inner.with_soft_limit_hint(limit)
        return self if updated.same?(@inner)
        InstrumentedExec.new(updated, @profile_node, @trace_context)
      end

      def children : Array(ExecutionPlan)
        @inner.children
      end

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

      def describe(io : IO, indent : Int32 = 0) : Nil
        @inner.describe(io, indent)
      end

      def self.short_operator_type(plan : ExecutionPlan) : String
        full = plan.class.name
        if idx = full.rindex("::")
          full[(idx + 2)..]
        else
          full
        end
      end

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
          "querious.operator_name"      => @profile_node.name.as(AttributeValue),
          "querious.output_rows"        => 0_i64.as(AttributeValue),
          "querious.output_batches"     => 0_i64.as(AttributeValue),
          "querious.output_bytes"       => 0_i64.as(AttributeValue),
          "querious.elapsed_compute_ns" => wall_ns.as(AttributeValue),
          "querious.wall_time_ns"       => wall_ns.as(AttributeValue),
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
            "querious.operator_name"      => @node.name.as(AttributeValue),
            "querious.output_rows"        => @part_metrics.output_rows.as(AttributeValue),
            "querious.output_batches"     => @part_metrics.output_batches.as(AttributeValue),
            "querious.output_bytes"       => @part_metrics.output_bytes.as(AttributeValue),
            "querious.elapsed_compute_ns" => @part_metrics.elapsed_compute_ns.as(AttributeValue),
            "querious.wall_time_ns"       => wall_ns.as(AttributeValue),
            "querious.first_batch_ns"     => @part_metrics.first_batch_ns.as(AttributeValue),
            "querious.spill_bytes"        => @part_metrics.spill_bytes.as(AttributeValue),
          }
          if early_close
            attrs["querious.early_close"] = true.as(AttributeValue)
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
