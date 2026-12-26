#pragma once

#include <Columns/ColumnArray.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Core/Block_fwd.h>
#include <Storages/TimeSeries/TimeSeriesRollupCache.h>
#include <Storages/TimeSeries/TimeSeriesRollupRange.h>
#include <bitset>
#include <chrono>

namespace DB
{

/// One immutable segment once published. A pending segment belongs to a single writer.
struct TimeSeriesRollupCacheEntry
{
    ~TimeSeriesRollupCacheEntry();

    static constexpr Int64 BLOCK_POINTS = 128;
    using Coverage = std::bitset<BLOCK_POINTS>;

    /// Coverage includes evaluated timestamps that produced no samples for any label set.
    Coverage coverage;
    UInt64 generation;
    Int64 start;
    Int64 end;
    std::chrono::steady_clock::time_point created;
    IColumn::WrappedPtr tags;
    /// Dense rows use the array index as the grid slot. Sparse rows store one slot per value, including NaNs.
    IColumn::WrappedPtr values;
    VectorWithMemoryTracking<UInt8> slots;
    size_t width;
    bool owned_by_server = false;

    /// Coverage spans the block, but the columns hold only the segment after the immutable prefix.
    std::shared_ptr<const TimeSeriesRollupCacheEntry> prefix;
    size_t prefix_bytes = 0;

    Int64 segmentStart(Int64 step) const { return prefix ? prefix->end + step : start; }
    const ColumnArray & valueArray() const { return assert_cast<const ColumnArray &>(*values); }

    size_t bytes() const
    {
        const size_t tag_bytes = prefix && tags == prefix->tags ? 0 : tags->allocatedBytes();
        return prefix_bytes + sizeof(TimeSeriesRollupCacheEntry) + tag_bytes + values->allocatedBytes() + slots.capacity() * sizeof(UInt8);
    }

    size_t bytesToHandOver() const;
    bool hasEqualTags(const IColumn & other) const;
};

/// Shared by the cache and its readers. Each execution keeps its own cursors and pending writes.
struct TimeSeriesRollupCache::Lookup
{
    using Clock = std::chrono::steady_clock;
    using Entry = TimeSeriesRollupCacheEntry;
    using Coverage = Entry::Coverage;

    /// Consecutive grid points read from the same source within a block.
    struct ReadRange
    {
        Int64 start;
        Int64 end;
        bool from_cache;
    };

    /// The intersection of the stable query range with one cache block.
    struct BlockRange
    {
        UInt128 key;
        Int64 start;
        Int64 end;
        /// Check for competing writes even when the observed entry is stale or discarded during planning.
        std::weak_ptr<const Entry> observed;
        std::shared_ptr<const Entry> cached;
        VectorWithMemoryTracking<ReadRange> read_ranges;
        Coverage coverage_to_write;

        bool needsWrite() const { return coverage_to_write.any(); }

        bool isExactHit() const
        {
            return cached && !needsWrite() && cached->start == start && cached->end == end;
        }

        void planReadRanges(Int64 step, size_t slot);
        std::shared_ptr<const Entry> getReusablePrefix() const;
    };

    std::shared_ptr<TimeSeriesRollupCache> cache;
    Clock::time_point created = Clock::now();
    UInt32 time_scale;
    Int64 grid_step;
    size_t points_per_series;
    UInt64 generation = 0;
    size_t max_write_bytes = 0;
    std::shared_ptr<WriteBudget> write_budget{};
    VectorWithMemoryTracking<BlockRange> block_ranges{};
    /// Read-ahead extends only the last cache block, never the output grid.
    std::optional<Int64> prefetch_end{};

    Int64 queryEnd() const { return block_ranges.front().start + static_cast<Int64>(points_per_series - 1) * grid_step; }
    std::optional<TimeSeriesRollupRange> recentRange() const;
    /// Track newly allocated capacity, excluding any prefix that was already resident.
    bool accountWrite(const Entry & entry, size_t & reserved_bytes) const;
    std::shared_ptr<Entry> createEntry(const BlockRange & block_range, const Block & header) const;
    bool tryPublish(const BlockRange & block_range, const std::shared_ptr<Entry> & entry) const;

    bool splitIntoBlocks(UInt128 query_key, Int64 start, Int64 stable_end);
    bool loadCachedBlocks(Int128 deadline, Int64 multiplier);
};

/// Only `lookup` is passed to the execution pipeline.
struct TimeSeriesRollupCache::ReadPlan
{
    Lookup lookup;
    VectorWithMemoryTracking<TimeSeriesRollupRange> missing{};

    bool isFullHit() const { return missing.empty(); }
    bool isTailRefresh() const;
    bool collectMissingRanges();
    void planReadAhead(const TimeSeriesSettings & settings, Int64 window, Int128 deadline, UInt64 max_steps);

private:
    void addMissingRange(Int64 start, Int64 end);
    void coalesceScans();
};

}
