# querious-tracing

`ExecutionPlan` instrumentation, OpenTelemetry-compatible span & operator metrics capture, `EXPLAIN ANALYZE`, Graphviz DOT, Mermaid, Chrome Trace JSON (Perfetto), and Brendan Gregg Folded Flamegraph exporters for the [Querious](https://github.com/querious-cr/querious) query engine.

## Features

- **Thread-Safe Operator & Partition Metrics (`OperatorMetrics`, `PartitionMetrics`)**:
  - Atomic counters for `output_rows`, `output_batches`, `output_bytes`, `elapsed_compute_ns`, `wall_time_ns`, `first_batch_ns`, `spill_bytes`, and `partitions_executed`.
- **OpenTelemetry-Compatible Spans (`TraceSpan`, `SpanExporter`)**:
  - 32-hex `trace_id`, 16-hex `span_id`, `parent_span_id` operator DAG linkage, OTLP/JSON serialization (`to_otlp_json` & `TraceSpan.otlp_resource_spans_json`).
  - Built-in `InMemorySpanExporter`, `JsonlSpanExporter`, and `CallbackSpanExporter` (for direct ingestion into downstream trace stores such as `sequins-pro`).
- **Transparent Plan Instrumentation (`InstrumentedExec`, `TracingPhysicalOptimizerRule`, `QueryProfiler`)**:
  - Wraps every operator in an `ExecutionPlan` tree preserving exact `schema`, `output_partitioning`, `output_ordering`, `boundedness`/`unbounded?`, `required_input_distribution`, `children`, and `with_new_children`.
  - Captures errors cleanly on failure and handles parallel multi-partition execution (`-Dexecution_context`).
- **5 Built-In Profile Exporters (`PlanProfile`)**:
  - `explain_analyze`: Indented operator tree with rows, batches, bytes, compute ms, % share, and rows/sec
  - `to_dot`: Graphviz DOT digraph heat-colored by compute share
  - `to_mermaid`: Mermaid `flowchart TD` diagram with operator stats
  - `to_chrome_trace_json`: Perfetto / `chrome://tracing` JSON Trace Event Format
  - `to_folded_flamegraph`: Collapsed stacks format (`Root;SortExec;HashAggregateExec;MemorySourceExec 1420`) for `flamegraph.pl` / `speedscope`

## Usage

```crystal
require "querious-tracing"

exporter = Querious::Tracing::InMemorySpanExporter.new
result = Querious::Tracing::QueryProfiler.profile(session, "SELECT * FROM events", exporter: exporter)
puts result.profile.explain_analyze
result.release
```

## License

MIT
