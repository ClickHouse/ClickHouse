#pragma once

#include <Columns/IColumn_fwd.h>

#include <cstddef>
#include <memory>


namespace DB
{

/// Query-private streaming seam exposed by typed `timeSeries{Rate,Increase,Delta}ToGrid`
/// implementations for ordered bucketed `TimeSeries` execution.
///
/// Expected caller protocol per series:
///   1. Call `addRawSamples(...)` one or more times for all rows belonging to the
///      current external time bucket (including rows from multiple unmerged parts).
///   2. Call `finishExternalBucket(...)` once all samples for that external bucket
///      have been fed. This collapses duplicate timestamps within the bucket using
///      `TimeSeriesDuplicateTimestampRule::floatSampleWinner` and compacts the bucket
///      into per-grid-bucket summaries.
///   3. Repeat (1)-(2) in strictly ascending external bucket order.
///   4. Call `insertStreamingResultInto(...)` after the final `finishExternalBucket(...)`.
///   5. Optionally call `resetStreamingState(...)` to reuse the state for the next series.
///
/// Normalization order when `filter_stale_markers` is true:
///   Prometheus stale markers (`PROMETHEUS_STALE_MARKER_BITS`, `0x7ff0000000000002`)
///   are removed BEFORE samples enter per-bucket deduplication, matching the SQL
///   selector path (`fromSelector.cpp`). Ordinary NaN payloads (including NaN bit
///   patterns below `0x7ff0000000000002`, such as `0x7ff0000000000001`) are preserved.
class ITimeSeriesRateToGridStreaming
{
public:
    /// Explicit, per-series limits supplied by the executor. Zero permits no items.
    /// Charge input before filtering/deduplication and count distinct populated internal
    /// buckets across all external buckets. A long first window can span many more
    /// buckets than there are result points.
    struct Limits
    {
        size_t max_raw_samples = 0;
        size_t max_grid_buckets = 0;
    };

    struct StreamingStateBase
    {
        virtual ~StreamingStateBase() = default;
    };

    using StatePtr = std::unique_ptr<StreamingStateBase>;

    virtual ~ITimeSeriesRateToGridStreaming() = default;

    /// The state pins the shared aggregate instance whose grid defines the bucket indices.
    /// After a failed update the caller must discard or reset the state, never emit partial data.
    [[nodiscard]] virtual StatePtr createStreamingState(Limits limits) const = 0;

    /// Start a new series with the same limits. Only small buffers are retained.
    virtual void resetStreamingState(StreamingStateBase & state) const = 0;

    /// Appends `[row_begin, row_end)` from flat `(timestamp_column, value_column)` arrays
    /// belonging to the current external bucket.
    /// When `filter_stale_markers` is true, Prometheus stale markers are dropped before
    /// per-bucket timestamp deduplication.
    /// Checking the bucket limit can detect backwards input early and throw `INCORRECT_DATA`
    /// here instead of at `finishExternalBucket`.
    virtual void addRawSamples(
        StreamingStateBase & state,
        const IColumn & timestamp_column,
        const IColumn & value_column,
        size_t row_begin,
        size_t row_end,
        bool filter_stale_markers) const = 0;

    /// Finalizes the current external bucket: collapses duplicate timestamps across all
    /// chunks/parts fed since the previous call and compacts into grid-bucket summaries.
    /// Throws `INCORRECT_DATA` if any accepted sample overlaps or precedes an
    /// already-compacted external bucket, even across different grid buckets.
    virtual void finishExternalBucket(StreamingStateBase & state) const = 0;

    /// Writes the computed grid array (`Array(Nullable(Float64))`) for the finished series.
    /// Throws `LOGICAL_ERROR` if there is an unfinished external bucket or a failed update.
    /// On exception the destination has no partial row and the finished state can be retried.
    virtual void insertStreamingResultInto(const StreamingStateBase & state, IColumn & to) const = 0;
};

}
