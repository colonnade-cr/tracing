require "json"
require "random/secure"
require "queryflow-common"
require "queryflow-engine"

require "./queryflow/tracing/metrics"
require "./queryflow/tracing/span"
require "./queryflow/tracing/instrumented_exec"
require "./queryflow/tracing/exporters"
require "./queryflow/tracing/optimizer_rule"

module QueryFlow
  # Transparent `ExecutionPlan` instrumentation, OpenTelemetry-compatible span
  # capture (`TraceSpan`, `SpanExporter`), thread-safe per-operator &
  # per-partition metrics (`OperatorMetrics`, `PartitionMetrics`), and 5
  # built-in profile exporters (`EXPLAIN ANALYZE`, Graphviz DOT, Mermaid,
  # Chrome Trace JSON / Perfetto, and Folded Flamegraph).
  #
  # ```
  # require "queryflow-tracing"
  #
  # session = QueryFlow::Session.new
  # exporter = QueryFlow::Tracing::InMemorySpanExporter.new
  # result = QueryFlow::Tracing::QueryProfiler.profile(
  #   session,
  #   "SELECT 1 + 2 AS total",
  #   exporter: exporter,
  # )
  # puts result.profile.explain_analyze
  # result.release
  # ```
  module Tracing
    # Current semantic version of the `queryflow-tracing` shard.
    VERSION = "0.1.0"
  end
end
