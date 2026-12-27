#pragma once

#include <Interpreters/Cache/IQueryConditionCacheSink.h>
#include <Common/MapWithMemoryTracking.h>

#include <memory>
#include <mutex>
#include <tuple>
#include <vector>

namespace DB
{

/// Skippable-mark facts discovered by a stateless worker, pending contribution to the coordinator's
/// query condition cache. Writes of the same part and condition are merged during the scan; the finished
/// status reply sends the result (see `getEntries`).
class QueryConditionCacheDelta : public IQueryConditionCacheSink
{
public:
    /// The facts of one part under one condition, mirroring the arguments of write.
    struct Entry
    {
        UUID table_id;
        String part_name;
        UInt64 condition_hash = 0;
        String condition;
        MarkRanges unmatched_marks;
        size_t marks_count = 0;
        bool has_final_mark = false;
    };
    using Entries = std::vector<Entry>;
    using EntriesPtr = std::shared_ptr<const Entries>;

    /// Record one fact; thread-safe (the pipeline scans parts in parallel).
    void write(
        const UUID & table_id, const String & part_name, UInt64 condition_hash, const String & condition,
        const MarkRanges & mark_ranges, size_t marks_count, bool has_final_mark) override;

    /// The entries with sorted, coalesced ranges. Called once the scan is over: the first call freezes them and
    /// later writes are an error. Every call returns the same entries, because the status of a finished task is
    /// sent again until the coordinator acknowledges it.
    EntriesPtr getEntries();

private:
    using Key = std::tuple<UUID, String, UInt64>;

    std::mutex mutex;
    MapWithMemoryTracking<Key, Entry> entries_by_key;
    EntriesPtr frozen;
};

using QueryConditionCacheDeltaPtr = std::shared_ptr<QueryConditionCacheDelta>;

}
