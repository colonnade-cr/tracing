require "queryflow-common"
require "queryflow-engine"
require "./metrics"
require "./span"
require "./instrumented_exec"
require "./exporters"

module QueryFlow
  module Tracing
    # `PhysicalOptimizerRule` that instruments an entire `ExecutionPlan` tree
    # under a shared `TraceContext`, capturing per-operator metrics and emitting
    # OpenTelemetry-compatible `TraceSpan`s.
    #
    # ```
    # exporter = QueryFlow::Tracing::InMemorySpanExporter.new
    # rule = QueryFlow::Tracing::TracingPhysicalOptimizerRule.new(
    #   exporter: exporter,
    #   query_name: "monthly_revenue",
    # )
    # ```
    class TracingPhysicalOptimizerRule
      include QueryFlow::PhysicalOptimizerRule

      # Optional `SpanExporter` wired into newly created `TraceContext`s.
      getter exporter : SpanExporter?

      # Query label assigned to newly created `TraceContext`s.
      getter query_name : String

      # Most recent `TraceContext` created or reused by `#optimize`.
      getter last_trace_context : TraceContext?

      @explicit_context : TraceContext?

      # Creates a tracing physical optimizer rule with an optional `exporter`,
      # `query_name`, or pre-constructed `trace_context`.
      def initialize(
        @exporter : SpanExporter? = nil,
        @query_name : String = "query",
        trace_context : TraceContext? = nil,
      )
        @explicit_context = trace_context
      end

      # Returns the optimizer rule name (`"tracing"`).
      def name : String
        "tracing"
      end

      # Rewrites `plan` so every operator in the tree is wrapped with `InstrumentedExec`.
      def optimize(plan : ExecutionPlan, config : PhysicalOptimizerConfig) : ExecutionPlan
        ctx = @explicit_context || TraceContext.new(query_name: @query_name, exporter: @exporter)
        @last_trace_context = ctx
        wrapped = instrument_tree(plan, ctx, ctx.root_span_id)
        ctx.root_node = wrapped.profile_node
        wrapped
      end

      # Instruments `plan` recursively under `ctx` with `parent_span_id` linkage.
      def self.instrument(
        plan : ExecutionPlan,
        ctx : TraceContext,
        parent_span_id : String? = nil,
      ) : InstrumentedExec
        rule = new(exporter: ctx.exporter, query_name: ctx.query_name, trace_context: ctx)
        wrapped = rule.instrument_tree(plan, ctx, parent_span_id || ctx.root_span_id)
        ctx.root_node = wrapped.profile_node
        wrapped
      end

      # :nodoc:
      protected def instrument_tree(
        plan : ExecutionPlan,
        ctx : TraceContext,
        parent_span_id : String,
      ) : InstrumentedExec
        return plan if plan.is_a?(InstrumentedExec)

        op_span_id = IdGenerator.next_span_id
        node_id = ctx.next_node_id
        op_type = InstrumentedExec.short_operator_type(plan)
        op_name = InstrumentedExec.first_describe_line(plan)

        orig_children = plan.children
        child_nodes = Array(OperatorProfileNode).new(orig_children.size)

        rewritten = if orig_children.empty?
                      plan
                    else
                      wrapped_children = Array(ExecutionPlan).new(orig_children.size)
                      orig_children.each do |c|
                        wc = instrument_tree(c, ctx, op_span_id)
                        wrapped_children << wc
                        child_nodes << wc.profile_node
                      end
                      begin
                        plan.with_new_children(wrapped_children)
                      rescue UnsupportedError
                        child_nodes.clear
                        plan
                      end
                    end

        profile_node = OperatorProfileNode.new(
          id: node_id,
          name: op_name,
          operator_type: op_type,
          span_id: op_span_id,
          parent_span_id: parent_span_id,
          metrics: OperatorMetrics.new,
          children: child_nodes,
        )

        InstrumentedExec.new(rewritten, profile_node, ctx)
      end
    end

    # Result returned by `QueryProfiler.profile`, owning collected `RecordBatch`es
    # alongside the `PlanProfile` and all emitted `TraceSpan`s.
    struct ProfileResult
      # Collected output `Arrow::RecordBatch`es produced by the profiled query.
      getter batches : Array(Arrow::RecordBatch)

      # Captured `PlanProfile` containing the operator tree, metrics, and export helpers.
      getter profile : PlanProfile

      # All `TraceSpan`s emitted during execution of the profiled query.
      getter spans : Array(TraceSpan)

      # Creates a `ProfileResult` bundling output batches, execution profile, and spans.
      def initialize(
        @batches : Array(Arrow::RecordBatch),
        @profile : PlanProfile,
        @spans : Array(TraceSpan),
      )
      end

      # Releases all Arrow buffers held by `#batches` and clears the batch array.
      def release : Nil
        @batches.each(&.release)
        @batches.clear
      end
    end

    # High-level convenience profiler for executing a SQL query, `LogicalPlan`,
    # `LogicalPlanBuilder`, or `ExecutionPlan` with full operator instrumentation
    # and OpenTelemetry span capture.
    #
    # ```
    # session = QueryFlow::Session.new
    # result = QueryFlow::Tracing::QueryProfiler.profile(session, "SELECT 42 AS answer")
    # puts result.profile.explain_analyze
    # puts result.profile.to_folded_flamegraph
    # result.release
    # ```
    module QueryProfiler
      extend self

      # Profiles a SQL query string against `session`.
      def profile(
        session : Session,
        sql : String,
        exporter : SpanExporter? = nil,
        query_name : String? = nil,
        cancellation : CancellationToken = CancellationToken.new,
      ) : ProfileResult
        logical = session.sql(sql)
        profile(session, logical, exporter: exporter, query_name: query_name || sql, cancellation: cancellation)
      end

      # Scoped block form of `.profile(session, sql)`: yields the `ProfileResult` and
      # deterministically releases all collected batches when the block exits.
      def profile(
        session : Session,
        sql : String,
        exporter : SpanExporter? = nil,
        query_name : String? = nil,
        cancellation : CancellationToken = CancellationToken.new,
        & : ProfileResult -> U
      ) : U forall U
        result = profile(session, sql, exporter: exporter, query_name: query_name, cancellation: cancellation)
        begin
          yield result
        ensure
          result.release
        end
      end

      # Profiles a `LogicalPlan` or `LogicalPlanBuilder` against `session`.
      def profile(
        session : Session,
        plan : LogicalPlan | LogicalPlanBuilder,
        exporter : SpanExporter? = nil,
        query_name : String? = nil,
        cancellation : CancellationToken = CancellationToken.new,
      ) : ProfileResult
        cfg = session.config
        env = session.runtime_env
        logical = plan.is_a?(LogicalPlanBuilder) ? plan.build : plan

        env.increment_active_queries
        begin
          base_parts = Math.max(env.target_partitions, cfg.target_partitions)
          eff_parts = env.effective_target_partitions(base_parts)
          phys = session.create_physical_plan(logical, target_partitions_override: eff_parts)
          if phys.output_partitions > 1
            phys = Physical::CoalescePartitionsExec.new(phys)
          end

          task_ctx = TaskContext.new(
            env,
            cancellation,
            max_groups: cfg.max_groups,
            query_timeout: cfg.query_timeout,
            disk_manager: env.disk_manager,
            spill_memory_budget: cfg.spill_memory_budget || env.spill_memory_budget,
            scan_bytes_limit: cfg.scan_bytes_limit,
            memory_limit_bytes: cfg.memory_limit_bytes,
            state_store: env.state_store,
          )

          profile_physical(phys, context: task_ctx, exporter: exporter, query_name: query_name || "query")
        ensure
          env.decrement_active_queries
        end
      end

      # Scoped block form of `.profile(session, plan)`: yields the `ProfileResult` and
      # deterministically releases all collected batches when the block exits.
      def profile(
        session : Session,
        plan : LogicalPlan | LogicalPlanBuilder,
        exporter : SpanExporter? = nil,
        query_name : String? = nil,
        cancellation : CancellationToken = CancellationToken.new,
        & : ProfileResult -> U
      ) : U forall U
        result = profile(session, plan, exporter: exporter, query_name: query_name, cancellation: cancellation)
        begin
          yield result
        ensure
          result.release
        end
      end

      # Profiles a pre-built physical `ExecutionPlan` directly.
      def profile_physical(
        plan : ExecutionPlan,
        context : TaskContext = TaskContext.new,
        exporter : SpanExporter? = nil,
        query_name : String = "query",
      ) : ProfileResult
        root_plan = plan.output_partitions > 1 ? Physical::CoalescePartitionsExec.new(plan) : plan
        trace_ctx = TraceContext.new(query_name: query_name, exporter: exporter)
        instrumented = TracingPhysicalOptimizerRule.instrument(root_plan, trace_ctx)

        batches = [] of Arrow::RecordBatch
        total_rows = 0_i64
        total_bytes = 0_i64

        begin
          stream = instrumented.execute(0, context)
          stream.each_batch do |b|
            total_rows += b.row_count.to_i64
            total_bytes += ColumnarSpillCodec.estimate_batch_bytes(b)
            batches << b
          end
          trace_ctx.finish_root_span(
            status_ok: true,
            output_rows: total_rows,
            output_batches: batches.size.to_i64,
            output_bytes: total_bytes,
          )
        rescue ex
          batches.each(&.release)
          batches.clear
          trace_ctx.finish_root_span(
            status_ok: false,
            error_message: ex.message || ex.class.name,
            output_rows: total_rows,
            output_batches: 0_i64,
            output_bytes: total_bytes,
          )
          raise ex
        end

        prof = trace_ctx.build_profile
        ProfileResult.new(batches, prof, prof.spans)
      end
    end
  end
end
