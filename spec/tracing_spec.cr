require "./spec_helper"

private def make_checked_pool : Querious::Columnar::MemoryPool
  Querious::Columnar::MemoryPool.new(max_cache_bytes: 0_i64)
end

private class FailingExec < Querious::ExecutionPlan
  getter schema : Querious::Columnar::Schema
  @fail_on_execute : Bool

  def initialize(@schema : Querious::Columnar::Schema, @fail_on_execute : Bool = false)
  end

  def boundedness : Querious::Boundedness
    Querious::Boundedness::Bounded
  end

  def children : Array(Querious::ExecutionPlan)
    [] of Querious::ExecutionPlan
  end

  def execute(partition : Int32, context : Querious::TaskContext) : Querious::RecordBatchStream
    raise Querious::ExecutionError.new("boom on execute") if @fail_on_execute
    FailingStream.new(@schema)
  end

  def describe(io : IO, indent : Int32 = 0) : Nil
    write_line(io, indent, "FailingExec")
  end

  private class FailingStream < Querious::RecordBatchStream
    getter schema : Querious::Columnar::Schema

    def initialize(@schema : Querious::Columnar::Schema)
    end

    def next_message : Querious::StreamMessage
      raise Querious::ExecutionError.new("boom on next_message")
    end

    def close : Nil
    end
  end
end

describe Querious::Tracing do
  it "profiles a multi-operator SQL query (Filter + HashJoin + HashAggregate + Sort) with exact counts, span linkage, and all 5 exporters" do
    pool = make_checked_pool
    env = Querious::RuntimeEnv.new(memory_pool: pool)
    session = Querious::Session.new(runtime_env: env)

    # Orders table: 4 batches x 250 rows = 1,000 rows
    orders_schema = Querious::Columnar::Schema.new([
      Querious::Columnar::Field.new("order_id", Querious::Columnar::DataType.int64, nullable: false),
      Querious::Columnar::Field.new("cust_id", Querious::Columnar::DataType.int64, nullable: false),
      Querious::Columnar::Field.new("amount", Querious::Columnar::DataType.int64, nullable: false),
    ])
    order_batches = Array(Querious::Columnar::RecordBatch).new(4) do |b|
      base = b.to_i64 * 250_i64
      oids = Querious::Columnar::Int64Array.from_values(Array(Int64).new(250) { |i| base + i }, pool: pool)
      cids = Querious::Columnar::Int64Array.from_values(Array(Int64).new(250) { |i| (base + i) % 10_i64 }, pool: pool)
      amts = Querious::Columnar::Int64Array.from_values(Array(Int64).new(250) { |i| ((base + i) % 100_i64) + 1_i64 }, pool: pool)
      Querious::Columnar::RecordBatch.new(
        orders_schema,
        [oids.as(Querious::Columnar::ColumnArray), cids.as(Querious::Columnar::ColumnArray), amts.as(Querious::Columnar::ColumnArray)],
      )
    end
    orders_tbl = session.register_batches("orders", orders_schema, order_batches)

    # Customers table: 10 rows
    cust_schema = Querious::Columnar::Schema.new([
      Querious::Columnar::Field.new("id", Querious::Columnar::DataType.int64, nullable: false),
      Querious::Columnar::Field.new("region", Querious::Columnar::DataType.utf8_view, nullable: false),
    ])
    c_ids = Querious::Columnar::Int64Array.from_values((0_i64...10_i64).to_a, pool: pool)
    c_regs = Querious::Columnar::Utf8ViewArray.from_values(
      Array(String).new(10) { |i| i < 5 ? "us-east" : "eu-west" },
      pool: pool,
    )
    cust_tbl = session.register_batches(
      "customers",
      cust_schema,
      [Querious::Columnar::RecordBatch.new(cust_schema, [c_ids.as(Querious::Columnar::ColumnArray), c_regs.as(Querious::Columnar::ColumnArray)])],
    )

    begin
      mem_exp = Querious::Tracing::InMemorySpanExporter.new
      sql = <<-SQL
        SELECT c.region, COUNT(*) AS cnt, SUM(o.amount) AS total
        FROM orders o
        INNER JOIN customers c ON o.cust_id = c.id
        WHERE o.amount > 50
        GROUP BY c.region
        ORDER BY region
      SQL

      res = Querious::Tracing::QueryProfiler.profile(session, sql, exporter: mem_exp, query_name: "regional_sales")
      begin
        # 1. Verify exact query results (500 rows with amount 51..100, split 250/250 across 2 regions)
        total_rows = res.batches.sum(&.row_count)
        total_rows.should eq(2)

        # 2. Verify profile tree captures Sort, HashAggregate, HashJoin, Filter, MemorySource
        all_nodes = res.profile.all_nodes
        op_types = all_nodes.map(&.operator_type)
        op_types.includes?("SortExec").should be_true
        op_types.includes?("HashAggregateExec").should be_true
        op_types.includes?("HashJoinExec").should be_true
        op_types.includes?("FilterExec").should be_true
        op_types.includes?("MemorySourceExec").should be_true

        # Verify exact output rows/batches/bytes on key operators
        sort_node = all_nodes.find { |n| n.operator_type == "SortExec" }.not_nil!
        sort_node.metrics.output_rows.should eq(2_i64)
        sort_node.metrics.output_batches.should eq(1_i64)
        sort_node.metrics.output_bytes.should be > 0_i64

        join_node = all_nodes.find { |n| n.operator_type == "HashJoinExec" }.not_nil!
        join_node.metrics.output_rows.should eq(500_i64)

        filter_node = all_nodes.find { |n| n.operator_type == "FilterExec" }.not_nil!
        filter_node.metrics.output_rows.should eq(500_i64)

        # 3. Verify OTel trace_id & parent-child span_id linkage
        spans = res.spans
        spans.size.should eq(mem_exp.size)
        spans.size.should be >= 6

        trace_id = res.profile.trace_id
        trace_id.size.should eq(32)
        trace_id.matches?(/\A[0-9a-f]{32}\z/).should be_true

        span_ids = Set(String).new
        spans.each do |s|
          s.trace_id.should eq(trace_id)
          s.span_id.size.should eq(16)
          s.span_id.matches?(/\A[0-9a-f]{16}\z/).should be_true
          span_ids.includes?(s.span_id).should be_false # unique span IDs
          span_ids << s.span_id
          s.status_ok?.should be_true
          s.end_time_unix_nano.should be >= s.start_time_unix_nano
        end

        root_spans = spans.select { |s| s.parent_span_id.nil? }
        root_spans.size.should eq(1)
        root_spans.first.name.should eq("regional_sales")

        spans.each do |s|
          if pid = s.parent_span_id
            span_ids.includes?(pid).should be_true
          end
        end

        # Verify OTLP JSON envelope parses cleanly
        otlp_json = mem_exp.to_otlp_json("querious-test")
        parsed_otlp = JSON.parse(otlp_json)
        otlp_spans = parsed_otlp["resourceSpans"][0]["scopeSpans"][0]["spans"].as_a
        otlp_spans.size.should eq(spans.size)

        # 4. Verify all 5 visual/text exporters
        explain = res.profile.explain_analyze
        explain.should contain("SortExec")
        explain.should contain("HashAggregateExec")
        explain.should contain("HashJoinExec")
        explain.should contain("rows=500")
        explain.should contain("batches=")
        explain.should contain("bytes=")
        explain.should contain("compute=")
        explain.should contain("rows/s")

        dot = res.profile.to_dot
        dot.should start_with("digraph querious_plan {")
        dot.should contain("SortExec")
        dot.should contain("fillcolor=")
        dot.should contain("->")

        mermaid = res.profile.to_mermaid
        mermaid.should start_with("flowchart TD\n")
        mermaid.should contain("SortExec")
        mermaid.should contain("-->")

        chrome_json = res.profile.to_chrome_trace_json
        chrome = JSON.parse(chrome_json)
        events = chrome["traceEvents"].as_a
        events.size.should eq(spans.size)
        events.first["ph"].as_s.should eq("X")
        events.first["cat"].as_s.should eq("querious.operator")
        events.first["args"]["trace_id"].as_s.should eq(trace_id)

        folded = res.profile.to_folded_flamegraph
        folded_lines = folded.lines.reject(&.empty?)
        folded_lines.size.should be >= 5
        folded_lines.each do |line|
          line.should start_with("Root;")
          parts = line.split(' ')
          parts.size.should eq(2)
          parts[1].to_i64.should be >= 1_i64
        end
      ensure
        res.release
      end
    ensure
      orders_tbl.release
      cust_tbl.release
    end

    pool.used_bytes.should eq(0_i64)
    pool.live_allocations.should eq(0_i64)
  end

  it "supports JsonlSpanExporter and CallbackSpanExporter" do
    pool = make_checked_pool
    env = Querious::RuntimeEnv.new(memory_pool: pool)
    session = Querious::Session.new(runtime_env: env)

    schema = Querious::Columnar::Schema.new([
      Querious::Columnar::Field.new("x", Querious::Columnar::DataType.int64, nullable: false),
    ])
    col = Querious::Columnar::Int64Array.from_values([1_i64, 2_i64, 3_i64], pool: pool)
    tbl = session.register_batches("nums", schema, [Querious::Columnar::RecordBatch.new(schema, [col.as(Querious::Columnar::ColumnArray)])])

    begin
      io = IO::Memory.new
      jsonl_exp = Querious::Tracing::JsonlSpanExporter.new(io, auto_flush: true)
      res1 = Querious::Tracing::QueryProfiler.profile(session, "SELECT x FROM nums WHERE x > 1", exporter: jsonl_exp)
      begin
        lines = io.to_s.lines.reject(&.empty?)
        lines.size.should eq(res1.spans.size)
        lines.each do |l|
          obj = JSON.parse(l)
          obj["traceId"].as_s.should eq(res1.profile.trace_id)
        end
      ensure
        res1.release
      end

      cb_names = [] of String
      cb_exp = Querious::Tracing::CallbackSpanExporter.new { |span| cb_names << span.operator_type }
      res2 = Querious::Tracing::QueryProfiler.profile(session, "SELECT x FROM nums", exporter: cb_exp)
      begin
        cb_names.size.should eq(res2.spans.size)
        cb_names.includes?("Query").should be_true
        cb_names.includes?("MemorySourceExec").should be_true
      ensure
        res2.release
      end
    ensure
      tbl.release
    end

    pool.used_bytes.should eq(0_i64)
    pool.live_allocations.should eq(0_i64)
  end

  it "captures error spans cleanly on operator failure during next_message and execute" do
    schema = Querious::Columnar::Schema.new([
      Querious::Columnar::Field.new("x", Querious::Columnar::DataType.int64, nullable: false),
    ])

    # 1. Failure inside next_message
    exp1 = Querious::Tracing::InMemorySpanExporter.new
    expect_raises(Querious::ExecutionError, "boom on next_message") do
      Querious::Tracing::QueryProfiler.profile_physical(FailingExec.new(schema, fail_on_execute: false), exporter: exp1, query_name: "failing_stream")
    end
    spans1 = exp1.spans
    spans1.size.should eq(2)
    spans1.all? { |s| !s.status_ok? }.should be_true
    spans1.any? { |s| s.error_message == "boom on next_message" && s.operator_type == "FailingExec" }.should be_true
    spans1.any? { |s| s.operator_type == "Query" && s.parent_span_id.nil? && !s.status_ok? }.should be_true

    # 2. Failure inside execute
    exp2 = Querious::Tracing::InMemorySpanExporter.new
    expect_raises(Querious::ExecutionError, "boom on execute") do
      Querious::Tracing::QueryProfiler.profile_physical(FailingExec.new(schema, fail_on_execute: true), exporter: exp2, query_name: "failing_exec")
    end
    spans2 = exp2.spans
    spans2.size.should eq(2)
    spans2.all? { |s| !s.status_ok? }.should be_true
    spans2.any? { |s| s.error_message == "boom on execute" && s.operator_type == "FailingExec" }.should be_true
  end

  it "instruments parallel multi-partition execution cleanly with zero MemoryPool leaks" do
    pool = make_checked_pool
    env = Querious::RuntimeEnv.default_parallel(memory_pool: pool, target_partitions: 4)
    session = Querious::Session.new(runtime_env: env)

    schema = Querious::Columnar::Schema.new([
      Querious::Columnar::Field.new("grp", Querious::Columnar::DataType.int64, nullable: false),
      Querious::Columnar::Field.new("v", Querious::Columnar::DataType.int64, nullable: false),
    ])
    batches = Array(Querious::Columnar::RecordBatch).new(8) do |b|
      grps = Querious::Columnar::Int64Array.from_values(Array(Int64).new(500) { |i| ((b * 500 + i) % 8).to_i64 }, pool: pool)
      vs = Querious::Columnar::Int64Array.from_values(Array(Int64).new(500) { |i| (i + 1).to_i64 }, pool: pool)
      Querious::Columnar::RecordBatch.new(schema, [grps.as(Querious::Columnar::ColumnArray), vs.as(Querious::Columnar::ColumnArray)])
    end
    tbl = session.register_batches("par_data", schema, batches)

    begin
      exp = Querious::Tracing::InMemorySpanExporter.new
      res = Querious::Tracing::QueryProfiler.profile(
        session,
        "SELECT grp, COUNT(*) AS c, SUM(v) AS s FROM par_data WHERE v > 100 GROUP BY grp ORDER BY grp",
        exporter: exp,
        query_name: "parallel_agg",
      )
      begin
        res.batches.sum(&.row_count).should eq(8)

        # Verify MemorySourceExec ran across multiple partitions
        scan_node = res.profile.all_nodes.find { |n| n.operator_type == "MemorySourceExec" }.not_nil!
        scan_node.metrics.partitions_executed.should eq(4)
        scan_node.metrics.output_rows.should eq(4_000_i64)
        scan_node.metrics.output_batches.should eq(8_i64)

        # Every emitted span must have a unique span_id and valid parent_span_id
        ids = res.spans.map(&.span_id).to_set
        ids.size.should eq(res.spans.size)
        res.spans.each do |s|
          if pid = s.parent_span_id
            ids.includes?(pid).should be_true
          end
        end

        # Chrome trace should contain multiple partition tids
        chrome = JSON.parse(res.profile.to_chrome_trace_json)
        tids = chrome["traceEvents"].as_a.map { |e| e["tid"].as_i }.to_set
        tids.size.should be >= 4
      ensure
        res.release
      end
    ensure
      tbl.release
    end

    pool.used_bytes.should eq(0_i64)
    pool.live_allocations.should eq(0_i64)
  end

  it "works as a PhysicalOptimizerRule preserving plan properties and handling early LIMIT close" do
    pool = make_checked_pool
    env = Querious::RuntimeEnv.new(memory_pool: pool)
    session = Querious::Session.new(runtime_env: env)
    exp = Querious::Tracing::InMemorySpanExporter.new
    rule = Querious::Tracing::TracingPhysicalOptimizerRule.new(exporter: exp, query_name: "rule_test")
    session.physical_optimizer.add_rule(rule)

    schema = Querious::Columnar::Schema.new([
      Querious::Columnar::Field.new("id", Querious::Columnar::DataType.int64, nullable: false),
    ])
    batches = Array(Querious::Columnar::RecordBatch).new(5) do |b|
      ids = Querious::Columnar::Int64Array.from_values(Array(Int64).new(100) { |i| (b * 100 + i).to_i64 }, pool: pool)
      Querious::Columnar::RecordBatch.new(schema, [ids.as(Querious::Columnar::ColumnArray)])
    end
    tbl = session.register_batches("lim_tbl", schema, batches)

    begin
      phys = session.create_physical_plan(session.sql("SELECT id FROM lim_tbl LIMIT 5"))
      phys.is_a?(Querious::Tracing::InstrumentedExec).should be_true
      inst = phys.as(Querious::Tracing::InstrumentedExec)
      inst.schema.size.should eq(1)
      inst.unbounded?.should be_false
      inst.output_partitioning.partition_count.should eq(1)
      inst.required_input_distribution.size.should eq(inst.children.size)

      out_batches = session.collect(session.sql("SELECT id FROM lim_tbl LIMIT 5"))
      begin
        out_batches.sum(&.row_count).should eq(5)
        ctx = rule.last_trace_context.not_nil!
        ctx.spans.size.should be >= 2
      ensure
        out_batches.each(&.release)
      end
    ensure
      tbl.release
    end

    pool.used_bytes.should eq(0_i64)
    pool.live_allocations.should eq(0_i64)
  end
end
