require "file_utils"
require "json"
require "../src/querious-tracing"

# Self-contained external validation suite for querious-tracing:
# Validates Querious::Tracing::QueryProfiler OTLP JSON export against Rust
# opentelemetry-proto 0.31 (`serde_json` deserialization into
# `ExportTraceServiceRequest`, verifying exact span count, parent-child span
# hierarchy, trace ID consistency, timestamps, and profiling attributes).
#
# Run from shards/querious-tracing:
#   crystal run -Dexecution_context interop/validate.cr

RS_DIR = File.join(__DIR__, "rs")
RS_BIN = File.join(RS_DIR, "target", "release", "tracing_interop_rs")

def run_cmd(cmd : String, args : Array(String), chdir : String? = nil) : {Int32, String, String}
  out_io = IO::Memory.new
  err_io = IO::Memory.new
  status = Process.run(cmd, args, output: out_io, error: err_io, chdir: chdir)
  {status.exit_code, out_io.to_s, err_io.to_s}
end

def ensure_rust_helper! : String
  needs_build = !File.exists?(RS_BIN)
  unless needs_build
    bin_mtime = File.info(RS_BIN).modification_time
    [File.join(RS_DIR, "Cargo.toml"), File.join(RS_DIR, "src", "main.rs")].each do |src|
      if File.exists?(src) && File.info(src).modification_time > bin_mtime
        needs_build = true
        break
      end
    end
  end

  if needs_build
    puts "  · Building Rust validator (cargo build --release in #{RS_DIR})..."
    STDOUT.flush
    code, out_s, err_s = run_cmd("cargo", ["build", "--release"], chdir: RS_DIR)
    raise "cargo build --release failed (exit=#{code}):\n#{err_s}\n#{out_s}" unless code == 0
  end
  RS_BIN
end

def assert_eq(actual, expected, label : String) : Nil
  unless actual == expected
    raise "Assertion failed (#{label}): expected #{expected.inspect}, got #{actual.inspect}"
  end
end

def assert_true(cond : Bool, label : String) : Nil
  raise "Assertion failed: #{label}" unless cond
end

puts "========================================================================"
puts "querious-tracing External Interop Validation vs. opentelemetry-proto 0.31"
puts "========================================================================"

t0 = Time.instant
work_dir = File.tempname("querious_tracing_interop")
Dir.mkdir_p(work_dir)

begin
  rust_bin = ensure_rust_helper!

  pool = Querious::Columnar::MemoryPool.new
  session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))

  schema = Querious::Columnar::Schema.new([
    Querious::Columnar::Field.new("id", Querious::Columnar::DataType.int64, nullable: false),
    Querious::Columnar::Field.new("region", Querious::Columnar::DataType.utf8_view, nullable: false),
    Querious::Columnar::Field.new("amount", Querious::Columnar::DataType.float64, nullable: false),
  ])

  n = 500
  regions = ["us-east", "us-west", "eu-west", "ap-south", "ap-east"]
  batch = Querious::Columnar::RecordBatch.new(schema, [
    Querious::Columnar::Int64Array.from_values(Array(Int64).new(n) { |i| i.to_i64 }, pool: pool),
    Querious::Columnar::Utf8ViewArray.from_values(Array(String).new(n) { |i| regions[i % regions.size] }, pool: pool),
    Querious::Columnar::Float64Array.from_values(Array(Float64).new(n) { |i| (i % 100).to_f64 + 1.5 }, pool: pool),
  ] of Querious::Columnar::ColumnArray)
  tbl = session.register_batches("orders", schema, [batch])

  begin
    sql = "SELECT region, COUNT(*) AS cnt, SUM(amount) AS total FROM orders WHERE amount > 20.0 GROUP BY region ORDER BY total DESC LIMIT 3"
    res = Querious::Tracing::QueryProfiler.profile(session, sql, query_name: "orders_agg_top3")
    begin
      assert_eq(res.batches.sum(&.row_count), 3, "profiled SQL result rows")
      assert_true(res.spans.size >= 3, "expected >= 3 operator spans, got #{res.spans.size}")
      assert_true(!res.profile.explain_analyze.empty?, "explain_analyze non-empty")
      assert_true(!res.profile.to_chrome_trace_json.empty?, "chrome trace JSON non-empty")
      assert_true(!res.profile.to_folded_flamegraph.empty?, "folded flamegraph non-empty")

      otlp_json = Querious::Tracing::TraceSpan.otlp_resource_spans_json(res.spans, service_name: "querious-validation")
      otlp_path = File.join(work_dir, "tracing_otlp.json")
      File.write(otlp_path, otlp_json)
      puts "  · QueryProfiler emitted #{res.spans.size} spans (trace_id=#{res.profile.trace_id}); exported #{otlp_json.bytesize}B OTLP JSON"

      code, out_s, err_s = run_cmd(rust_bin, [otlp_path])
      raise "tracing_interop_rs failed (exit=#{code}):\n#{err_s}\n#{out_s}" unless code == 0

      rep = JSON.parse(out_s)
      assert_eq(rep["proto_serde_ok"].as_bool, true, "opentelemetry-proto ExportTraceServiceRequest serde ok")
      assert_eq(rep["proto_span_count"].as_i, res.spans.size, "proto_span_count matches emitted spans")
      assert_eq(rep["root_span_count"].as_i, 1, "exactly 1 root span")
      assert_eq(rep["parent_link_count"].as_i, res.spans.size - 1, "all child spans linked to parent")
      assert_eq(rep["parent_links_valid"].as_bool, true, "all parentSpanIds resolve to valid spans")
      assert_eq(rep["unique_trace_ids"].as_i, 1, "all spans share 1 traceId")
      assert_true(rep["attribute_count"].as_i > 0, "profiling attributes present")
      assert_true(rep["errors"].as_a.empty?, "zero structural OTLP errors")

      puts "  · Rust opentelemetry-proto 0.31 verified ExportTraceServiceRequest " \
           "(spans=#{rep["proto_span_count"]}, parent_links=#{rep["parent_link_count"]}, attrs=#{rep["attribute_count"]})"
    ensure
      res.release
    end
  ensure
    tbl.release
  end

  elapsed_ms = (Time.instant - t0).total_milliseconds.round(1)
  puts "=> PASS querious-tracing (#{elapsed_ms}ms)"
rescue ex
  puts "=> FAIL querious-tracing: #{ex.class}: #{ex.message}"
  exit 1
ensure
  FileUtils.rm_rf(work_dir)
end
