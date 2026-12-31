require "./spec_helper"

describe "QueryFlow::Tracing::QueryProfiler.profile block form" do
  it "yields ProfileResult and releases collected batches on exit" do
    pool = Arrow::MemoryPool.new
    session = QueryFlow::Session.new(QueryFlow::RuntimeEnv.new(memory_pool: pool))
    exporter = QueryFlow::Tracing::InMemorySpanExporter.new

    rows = QueryFlow::Tracing::QueryProfiler.profile(session, "SELECT 42 AS answer", exporter: exporter) do |result|
      result.batches.sum(&.row_count)
    end

    rows.should eq(1)
    exporter.spans.should_not be_empty
    pool.used_bytes.should eq(0)
  end
end
