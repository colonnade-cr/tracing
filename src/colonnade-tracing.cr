require "json"
require "random/secure"
require "colonnade-common"
require "colonnade-engine"

require "./colonnade/tracing/metrics"
require "./colonnade/tracing/span"
require "./colonnade/tracing/instrumented_exec"
require "./colonnade/tracing/exporters"
require "./colonnade/tracing/optimizer_rule"

module Colonnade
  # Transparent `ExecutionPlan` instrumentation, OpenTelemetry-compatible span
  # capture (`TraceSpan`, `SpanExporter`), thread-safe per-operator &
  # per-partition metrics (`OperatorMetrics`, `PartitionMetrics`), and 5
  # built-in profile exporters (`EXPLAIN ANALYZE`, Graphviz DOT, Mermaid,
  # Chrome Trace JSON / Perfetto, and Folded Flamegraph).
  #
  # ```
  # require "colonnade-tracing"
  #
  # session = Colonnade::Session.new
  # exporter = Colonnade::Tracing::InMemorySpanExporter.new
  # result = Colonnade::Tracing::QueryProfiler.profile(
  #   session,
  #   "SELECT 1 + 2 AS total",
  #   exporter: exporter,
  # )
  # puts result.profile.explain_analyze
  # result.release
  # ```
  module Tracing
    # Current semantic version of the `colonnade-tracing` shard.
    VERSION = "0.1.0"
  end
end
