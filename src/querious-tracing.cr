require "json"
require "random/secure"
require "querious-common"
require "querious-engine"

require "./querious/tracing/metrics"
require "./querious/tracing/span"
require "./querious/tracing/instrumented_exec"
require "./querious/tracing/exporters"
require "./querious/tracing/optimizer_rule"

module Querious
  # Transparent `ExecutionPlan` instrumentation, OpenTelemetry-compatible span
  # capture (`TraceSpan`, `SpanExporter`), thread-safe per-operator &
  # per-partition metrics (`OperatorMetrics`, `PartitionMetrics`), and 5
  # built-in profile exporters (`EXPLAIN ANALYZE`, Graphviz DOT, Mermaid,
  # Chrome Trace JSON / Perfetto, and Folded Flamegraph).
  #
  # ```
  # require "querious-tracing"
  #
  # session = Querious::Session.new
  # exporter = Querious::Tracing::InMemorySpanExporter.new
  # result = Querious::Tracing::QueryProfiler.profile(
  #   session,
  #   "SELECT 1 + 2 AS total",
  #   exporter: exporter,
  # )
  # puts result.profile.explain_analyze
  # result.release
  # ```
  module Tracing
    # Current semantic version of the `querious-tracing` shard.
    VERSION = "0.1.0"
  end
end
