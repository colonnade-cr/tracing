require "json"
require "../src/querious-tracing"

private struct BenchResult
  include JSON::Serializable

  getter name : String
  getter iterations : Int32
  getter min_ms : Float64
  getter median_ms : Float64
  getter p95_ms : Float64
  getter ops_per_sec : Float64
  getter items_per_sec : Float64
  getter unit : String

  def initialize(
    @name : String,
    @iterations : Int32,
    @min_ms : Float64,
    @median_ms : Float64,
    @p95_ms : Float64,
    @ops_per_sec : Float64,
    @items_per_sec : Float64,
    @unit : String,
  )
  end
end

private struct BenchReport
  include JSON::Serializable

  getter shard : String
  getter benchmarks : Array(BenchResult)

  def initialize(@shard : String, @benchmarks : Array(BenchResult))
  end
end

private def run_bench(
  name : String,
  items_per_iter : Int64,
  unit : String,
  warmup : Int32 = 2,
  iterations : Int32 = 10,
  &block : -> Nil
) : BenchResult
  warmup.times { block.call }

  samples = Array(Float64).new(iterations)
  iterations.times do
    t0 = Time.instant
    block.call
    samples << (Time.instant - t0).total_milliseconds
  end

  samples.sort!
  min_ms = samples.first
  median_ms = if samples.size.odd?
                samples[samples.size // 2]
              else
                (samples[samples.size // 2 - 1] + samples[samples.size // 2]) / 2.0
              end
  p95_idx = ((samples.size - 1) * 0.95).ceil.to_i
  p95_ms = samples[Math.min(p95_idx, samples.size - 1)]

  ops_per_sec = median_ms > 0.0 ? 1000.0 / median_ms : 0.0
  items_per_sec = items_per_iter.to_f64 * ops_per_sec

  BenchResult.new(
    name: name,
    iterations: iterations,
    min_ms: min_ms.round(3),
    median_ms: median_ms.round(3),
    p95_ms: p95_ms.round(3),
    ops_per_sec: ops_per_sec.round(1),
    items_per_sec: items_per_sec.round(1),
    unit: unit,
  )
end

private def print_report(report : BenchReport, json_mode : Bool) : Nil
  if json_mode
    puts report.to_json
    return
  end

  puts "=== #{report.shard} benchmarks ==="
  puts "%-36s %5s %10s %10s %10s %14s %s" % {"benchmark", "iters", "min(ms)", "med(ms)", "p95(ms)", "throughput", "unit"}
  puts "-" * 98
  report.benchmarks.each do |b|
    puts "%-36s %5d %10.3f %10.3f %10.3f %14.1f %s" % {
      b.name, b.iterations, b.min_ms, b.median_ms, b.p95_ms, b.items_per_sec, b.unit,
    }
  end
end

json_mode = ARGV.includes?("--json")
results = [] of BenchResult
sink = 0_i64
pool = Querious::Columnar::MemoryPool.new

# 1. Instrumented multi-operator SQL query (50k rows: Filter + Aggregate + Sort)
env = Querious::RuntimeEnv.new(memory_pool: pool)
session = Querious::Session.new(runtime_env: env)
schema = Querious::Columnar::Schema.new([
  Querious::Columnar::Field.new("grp", Querious::Columnar::DataType.int64, nullable: false),
  Querious::Columnar::Field.new("val", Querious::Columnar::DataType.int64, nullable: false),
])
batches = Array(Querious::Columnar::RecordBatch).new(10) do |b|
  grps = Querious::Columnar::Int64Array.from_values(Array(Int64).new(5_000) { |i| ((b * 5_000 + i) & 63).to_i64 }, pool: pool)
  vals = Querious::Columnar::Int64Array.from_values(Array(Int64).new(5_000) { |i| (i % 1000).to_i64 }, pool: pool)
  Querious::Columnar::RecordBatch.new(schema, [grps.as(Querious::Columnar::ColumnArray), vals.as(Querious::Columnar::ColumnArray)])
end
tbl = session.register_batches("bench_events", schema, batches)

sql = "SELECT grp, COUNT(*), SUM(val) FROM bench_events WHERE val > 250 GROUP BY grp ORDER BY grp"
last_profile : Querious::Tracing::PlanProfile? = nil

results << run_bench("profile_sql_50k_rows", 50_000_i64, "rows/s", warmup: 2, iterations: 10) do
  res = Querious::Tracing::QueryProfiler.profile(session, sql)
  last_profile = res.profile
  sink &+= res.spans.size.to_i64
  res.release
end

# 2. All 5 profile exporters (EXPLAIN ANALYZE + DOT + Mermaid + Chrome Trace + Flamegraph)
prof = last_profile.not_nil!
results << run_bench("export_all_5_formats_1k", 1_000_i64, "exports/s", warmup: 2, iterations: 10) do
  local = 0_i64
  1_000.times do
    local &+= prof.explain_analyze.bytesize
    local &+= prof.to_dot.bytesize
    local &+= prof.to_mermaid.bytesize
    local &+= prof.to_chrome_trace_json.bytesize
    local &+= prof.to_folded_flamegraph.bytesize
  end
  sink &+= local
end

# 3. OTLP JSON span serialization (10k spans/iter)
sample_spans = prof.spans
results << run_bench("otlp_span_json_serialize_10k", 10_000_i64, "spans/s", warmup: 2, iterations: 10) do
  local = 0_i64
  10_000.times do |i|
    local &+= sample_spans[i % sample_spans.size].to_otlp_json.bytesize
  end
  sink &+= local
end

tbl.release

raise "unreachable" if sink == -1_i64
print_report(BenchReport.new("querious-tracing", results), json_mode)
