require "sync"
require "querious-common"
require "querious-engine"

module Querious
  module Tracing
    # Computes exact elapsed nanoseconds since monotonic `start` without float loss.
    @[AlwaysInline]
    def self.elapsed_ns(start : Time::Instant) : Int64
      span = start.elapsed
      ns = span.to_i.to_i64 * 1_000_000_000_i64 + span.nanoseconds.to_i64
      ns < 0_i64 ? 0_i64 : ns
    end

    def self.format_duration_ms(ns : Int64) : String
      sprintf("%.3fms", ns.to_f64 / 1_000_000.0)
    end

    def self.format_bytes(bytes : Int64) : String
      if bytes < 1024_i64
        "#{bytes}B"
      elsif bytes < 1024_i64 * 1024_i64
        sprintf("%.1fKiB", bytes.to_f64 / 1024.0)
      elsif bytes < 1024_i64 * 1024_i64 * 1024_i64
        sprintf("%.1fMiB", bytes.to_f64 / (1024.0 * 1024.0))
      else
        sprintf("%.1fGiB", bytes.to_f64 / (1024.0 * 1024.0 * 1024.0))
      end
    end

    def self.format_rows_per_sec(rows : Int64, compute_ns : Int64) : String
      return "0 rows/s" if rows <= 0_i64 || compute_ns <= 0_i64
      rps = rows.to_f64 / (compute_ns.to_f64 / 1_000_000_000.0)
      if rps >= 1_000_000.0
        sprintf("%.2fM rows/s", rps / 1_000_000.0)
      elsif rps >= 1_000.0
        sprintf("%.1fK rows/s", rps / 1_000.0)
      else
        sprintf("%.0f rows/s", rps)
      end
    end

    # Thread-safe counters for a single executed partition of an operator.
    class PartitionMetrics
      getter partition : Int32

      @output_rows = Atomic(Int64).new(0_i64)
      @output_batches = Atomic(Int64).new(0_i64)
      @output_bytes = Atomic(Int64).new(0_i64)
      @elapsed_compute_ns = Atomic(Int64).new(0_i64)
      @wall_time_ns = Atomic(Int64).new(0_i64)
      @first_batch_ns = Atomic(Int64).new(-1_i64)
      @spill_bytes = Atomic(Int64).new(0_i64)

      def initialize(@partition : Int32)
      end

      def output_rows : Int64
        @output_rows.get
      end

      def output_batches : Int64
        @output_batches.get
      end

      def output_bytes : Int64
        @output_bytes.get
      end

      def elapsed_compute_ns : Int64
        @elapsed_compute_ns.get
      end

      def wall_time_ns : Int64
        @wall_time_ns.get
      end

      def first_batch_ns : Int64
        v = @first_batch_ns.get
        v < 0_i64 ? 0_i64 : v
      end

      def has_first_batch? : Bool
        @first_batch_ns.get >= 0_i64
      end

      def spill_bytes : Int64
        @spill_bytes.get
      end

      @[AlwaysInline]
      def record_batch(rows : Int64, bytes : Int64, since_start_ns : Int64) : Nil
        @output_rows.add(rows) if rows > 0_i64
        @output_batches.add(1_i64)
        @output_bytes.add(bytes) if bytes > 0_i64
        if rows > 0_i64 && @first_batch_ns.get < 0_i64
          @first_batch_ns.compare_and_set(-1_i64, Math.max(0_i64, since_start_ns))
        end
      end

      @[AlwaysInline]
      def add_elapsed_compute_ns(ns : Int64) : Nil
        @elapsed_compute_ns.add(ns) if ns > 0_i64
      end

      def set_wall_time_ns(ns : Int64) : Nil
        @wall_time_ns.set(Math.max(0_i64, ns))
      end

      @[AlwaysInline]
      def add_spill_bytes(bytes : Int64) : Nil
        @spill_bytes.add(bytes) if bytes > 0_i64
      end
    end

    # Thread-safe atomic per-operator and per-partition execution metrics.
    class OperatorMetrics
      @output_rows = Atomic(Int64).new(0_i64)
      @output_batches = Atomic(Int64).new(0_i64)
      @output_bytes = Atomic(Int64).new(0_i64)
      @elapsed_compute_ns = Atomic(Int64).new(0_i64)
      @wall_time_ns = Atomic(Int64).new(0_i64)
      @first_batch_ns = Atomic(Int64).new(-1_i64)
      @spill_bytes = Atomic(Int64).new(0_i64)
      @partitions_executed = Atomic(Int32).new(0)

      @part_mutex = Sync::Mutex.new
      @partition_metrics = Hash(Int32, PartitionMetrics).new

      def output_rows : Int64
        @output_rows.get
      end

      def output_batches : Int64
        @output_batches.get
      end

      def output_bytes : Int64
        @output_bytes.get
      end

      def elapsed_compute_ns : Int64
        @elapsed_compute_ns.get
      end

      def wall_time_ns : Int64
        @wall_time_ns.get
      end

      def first_batch_ns : Int64
        v = @first_batch_ns.get
        v < 0_i64 ? 0_i64 : v
      end

      def spill_bytes : Int64
        @spill_bytes.get
      end

      def partitions_executed : Int32
        @partitions_executed.get
      end

      def partition_metrics : Hash(Int32, PartitionMetrics)
        @part_mutex.synchronize { @partition_metrics.dup }
      end

      def register_partition(partition : Int32) : PartitionMetrics
        @partitions_executed.add(1)
        @part_mutex.synchronize do
          @partition_metrics[partition] ||= PartitionMetrics.new(partition)
        end
      end

      @[AlwaysInline]
      def record_batch(rows : Int64, bytes : Int64, since_start_ns : Int64, pm : PartitionMetrics? = nil) : Nil
        @output_rows.add(rows) if rows > 0_i64
        @output_batches.add(1_i64)
        @output_bytes.add(bytes) if bytes > 0_i64
        if rows > 0_i64
          update_min_first_batch(Math.max(0_i64, since_start_ns))
        end
        pm.try(&.record_batch(rows, bytes, since_start_ns))
      end

      @[AlwaysInline]
      def add_elapsed_compute_ns(ns : Int64, pm : PartitionMetrics? = nil) : Nil
        @elapsed_compute_ns.add(ns) if ns > 0_i64
        pm.try(&.add_elapsed_compute_ns(ns))
      end

      def record_wall_time_ns(ns : Int64, pm : PartitionMetrics? = nil) : Nil
        clamped = Math.max(0_i64, ns)
        pm.try(&.set_wall_time_ns(clamped))
        # Aggregate wall time across parallel partitions tracks max wall duration
        loop do
          cur = @wall_time_ns.get
          break if clamped <= cur
          _, swapped = @wall_time_ns.compare_and_set(cur, clamped)
          break if swapped
        end
      end

      @[AlwaysInline]
      def add_spill_bytes(bytes : Int64, pm : PartitionMetrics? = nil) : Nil
        @spill_bytes.add(bytes) if bytes > 0_i64
        pm.try(&.add_spill_bytes(bytes))
      end

      def rows_per_sec : Float64
        ns = @elapsed_compute_ns.get
        rows = @output_rows.get
        return 0.0 if rows <= 0_i64 || ns <= 0_i64
        rows.to_f64 / (ns.to_f64 / 1_000_000_000.0)
      end

      private def update_min_first_batch(ns : Int64) : Nil
        loop do
          cur = @first_batch_ns.get
          break if cur >= 0_i64 && cur <= ns
          _, swapped = @first_batch_ns.compare_and_set(cur, ns)
          break if swapped
        end
      end
    end
  end
end
