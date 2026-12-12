#include <Interpreters/Cache/QueryConditionCacheDelta.h>

namespace DB
{

void QueryConditionCacheDelta::write(
    const UUID & table_id, const String & part_name, UInt64 condition_hash, const String & condition,
    const MarkRanges & mark_ranges, size_t marks_count, bool has_final_mark)
{
    if (mark_ranges.empty() && !has_final_mark)
        return; /// Nothing skippable to report.

    std::lock_guard lock(mutex);
    entries.push_back({table_id, part_name, condition_hash, condition, mark_ranges, marks_count, has_final_mark});
}

std::vector<QueryConditionCacheDelta::Entry> QueryConditionCacheDelta::getEntries()
{
    std::lock_guard lock(mutex);
    return entries; /// copy, not move: keep the buffer intact so a retried status poll can re-send it
}

}
