#include <Interpreters/Cache/QueryConditionCacheDelta.h>
#include <Common/Exception.h>

#include <algorithm>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

void QueryConditionCacheDelta::write(
    const UUID & table_id, const String & part_name, UInt64 condition_hash, const String & condition,
    const MarkRanges & mark_ranges, size_t marks_count, bool has_final_mark)
{
    if (mark_ranges.empty() && !has_final_mark)
        return; /// Nothing skippable to report.

    std::lock_guard lock(mutex);
    if (frozen)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Query condition cache entry for part {} written after the entries were sent", part_name);

    auto [it, inserted] = entries_by_key.try_emplace(Key{table_id, part_name, condition_hash});
    Entry & entry = it->second;
    if (inserted)
    {
        entry.table_id = table_id;
        entry.part_name = part_name;
        entry.condition_hash = condition_hash;
        entry.condition = condition;
        entry.marks_count = marks_count;
    }
    entry.unmatched_marks.insert(entry.unmatched_marks.end(), mark_ranges.begin(), mark_ranges.end());
    entry.has_final_mark = entry.has_final_mark || has_final_mark;
}

QueryConditionCacheDelta::EntriesPtr QueryConditionCacheDelta::getEntries()
{
    std::lock_guard lock(mutex);
    if (frozen)
        return frozen;

    auto result = std::make_shared<Entries>();
    result->reserve(entries_by_key.size());
    for (auto & [_, entry] : entries_by_key)
    {
        /// The chunks of a part arrive in any order and may repeat a range; sort and merge overlapping or adjacent ranges.
        auto & ranges = entry.unmatched_marks;
        std::ranges::sort(ranges, [](const MarkRange & lhs, const MarkRange & rhs) { return lhs.begin < rhs.begin; });
        MarkRanges coalesced;
        for (const auto & range : ranges)
        {
            if (!coalesced.empty() && range.begin <= coalesced.back().end)
                coalesced.back().end = std::max(coalesced.back().end, range.end);
            else
                coalesced.push_back(range);
        }
        ranges = std::move(coalesced);
        result->push_back(std::move(entry));
    }
    entries_by_key.clear();
    frozen = std::move(result);
    return frozen;
}

}
