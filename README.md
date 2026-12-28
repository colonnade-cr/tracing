# colonnade-tracing

`ExecutionPlan` instrumentation, OpenTelemetry-compatible span & operator metrics capture, `EXPLAIN ANALYZE`, Graphviz DOT, Mermaid, Chrome Trace JSON (Perfetto), and Brendan Gregg Folded Flamegraph exporters for the [Colonnade](https://github.com/colonnade-cr/colonnade) query engine.

Built on [`colonnade-cr/common`](https://github.com/colonnade-cr/common) and [`colonnade-cr/engine`](https://github.com/colonnade-cr/engine).

## Features

- **Thread-Safe Operator & Partition Metrics (`OperatorMetrics`, `PartitionMetrics`):**
  - Atomic counters for `output_rows`, `output_batches`, `output_bytes`, `elapsed_compute_ns`, `wall_time_ns`, `first_batch_ns`, `spill_bytes`, and `partitions_executed`.
- **OpenTelemetry-Compatible Spans (`TraceSpan`, `SpanExporter`, `IdGenerator`):**
  - 32-hex `trace_id`, 16-hex `span_id`, `parent_span_id` operator DAG linkage, OTLP/JSON serialization (`to_otlp_json` & `TraceSpan.otlp_resource_spans_json`).
  - Built-in `InMemorySpanExporter`, `JsonlSpanExporter`, and `CallbackSpanExporter` (for direct streaming into downstream OpenTelemetry collectors or trace stores).
- **Transparent Plan Instrumentation (`InstrumentedExec`, `TracingPhysicalOptimizerRule`, `QueryProfiler`):**
  - Wraps every operator in an `ExecutionPlan` tree preserving exact `schema`, `output_partitioning`, `output_ordering`, `boundedness`/`unbounded?`, `required_input_distribution`, `children`, and `with_new_children`.
  - Captures errors cleanly on failure and handles parallel multi-partition execution (`-Dexecution_context`).
- **5 Built-In Profile Exporters (`PlanProfile`):**
  - `explain_analyze`: Indented operator tree with rows, batches, bytes, compute ms, % share, and rows/sec
  - `to_dot`: Graphviz DOT digraph heat-colored by compute share
  - `to_mermaid`: Mermaid `flowchart TD` diagram with operator stats
  - `to_chrome_trace_json`: Perfetto / `chrome://tracing` JSON Trace Event Format
  - `to_folded_flamegraph`: Collapsed stacks format (`Root;SortExec;HashAggregateExec;MemorySourceExec 1420`) for `flamegraph.pl` / `speedscope`

## Installation

Add this to your application's `shard.yml`:

```yaml
dependencies:
  colonnade-tracing:
    github: colonnade-cr/tracing
    branch: main
```

## Usage

```crystal
require "colonnade-tracing"

session = Colonnade::Session.new
pool = session.memory_pool

schema = Arrow::Schema.new([
  Arrow::Field.new("event", Arrow::DataType.utf8_view, nullable: false),
  Arrow::Field.new("latency_ms", Arrow::DataType.float64, nullable: false),
])
batch = Arrow::RecordBatch.new(schema, [
  Arrow::Utf8ViewArray.from_values(["login", "query", "logout"], pool: pool),
  Arrow::Float64Array.from_values([12.4, 48.9, 5.1], pool: pool),
] of Arrow::ColumnArray)
table = session.register_batches("events", schema, [batch])

exporter = Colonnade::Tracing::InMemorySpanExporter.new
result = Colonnade::Tracing::QueryProfiler.profile(
  session,
  "SELECT event, latency_ms FROM events ORDER BY latency_ms DESC",
  exporter: exporter,
)
puts result.profile.explain_analyze
puts result.profile.to_mermaid
result.release
table.release
```

## Testing & Benchmarking

```bash
crystal spec
crystal spec -Dexecution_context
crystal run --release -Dexecution_context bench/benchmark.cr
```

## License

MIT
