#pragma once

#include <Interpreters/Cache/IQueryConditionCacheSink.h>

#include <mutex>
#include <vector>

namespace DB
{

/// Skippable-mark facts discovered by a stateless worker, pending contribution to the coordinator's
/// query condition cache. Appended during the scan; the finished status reply sends a copy (see `getEntries`).
class QueryConditionCacheDelta : public IQueryConditionCacheSink
{
public:
    /// One recorded fact, mirroring the arguments of write.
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

    /// Record one fact; thread-safe (the pipeline scans parts in parallel).
    void write(
        const UUID & table_id, const String & part_name, UInt64 condition_hash, const String & condition,
        const MarkRanges & mark_ranges, size_t marks_count, bool has_final_mark) override;

    /// Copy the recorded entries. Non-destructive: the coordinator's status poll may be retried, and a
    /// retry after the first response must be able to re-send the same facts (merging them again is
    /// idempotent, since QueryConditionCache::write is monotonic).
    std::vector<Entry> getEntries();

private:
    std::mutex mutex;
    std::vector<Entry> entries;
};

using QueryConditionCacheDeltaPtr = std::shared_ptr<QueryConditionCacheDelta>;

}
