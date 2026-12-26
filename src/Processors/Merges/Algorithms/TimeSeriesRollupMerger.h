#pragma once

#include <Processors/Chunk.h>
#include <Storages/TimeSeries/TimeSeriesRollupCacheLookup.h>
#include <atomic>
#include <optional>

namespace DB
{

class ExpressionActions;

/// Shared by the plan and its processors. Scalar operations apply to the result, never to cached values.
struct TimeSeriesRollupRead
{
    TimeSeriesRollupCache::Lookup lookup;
    size_t max_block_rows = 1;
    std::shared_ptr<ExpressionActions> scalar_actions;
};

using TimeSeriesRollupReadPtr = std::shared_ptr<const TimeSeriesRollupRead>;

/// Walk cached segments and optional fresh samples in tag order, one cursor per cache block.
class TimeSeriesRollupMerger
{
public:
    TimeSeriesRollupMerger(const Block & output_header_, TimeSeriesRollupReadPtr read_);
    ~TimeSeriesRollupMerger();

    Chunk readCached();

    void prepareWrites(const Block & input_header);
    Chunk merge(const ColumnPtr & tags, const ColumnPtr & samples);
    Chunk drain();
    void publish(const std::atomic<bool> & cancelled);

private:
    struct TagRow;
    struct SegmentCursor;
    struct BlockCursor;

    void recordReadPoints(size_t points) const;
    ColumnPtr applyScalarOperations(const ColumnPtr & samples) const;
    ColumnPtr samplesToGrid(const ColumnPtr & samples) const;
    Chunk makeOutputChunk(ColumnPtr tags, ColumnPtr samples);
    std::optional<size_t> alignedPointCount(const IColumn & tags) const;
    Chunk readAligned();
    Chunk mergeRows(std::optional<size_t> aligned_points, const IColumn * fresh_tags = nullptr, const ColumnArray * fresh_samples = nullptr);
    TagRow nextTagRow(TagRow next) const;

    template <typename Writer>
    Chunk mergeInto(Writer writer, std::optional<size_t> aligned_points, const IColumn * fresh_tags, const ColumnArray * fresh_samples);

    const Block & output_header;
    TimeSeriesRollupReadPtr read;
    const bool grid_output;
    VectorWithMemoryTracking<BlockCursor> cursors;
    const TimeSeriesRollupCacheEntry * reference_entry = nullptr;

    bool cached_read_initialized = false;
    VectorWithMemoryTracking<SegmentCursor *> aligned_sources;
    size_t next_aligned_row = 0;
};

}
