#pragma once

#include <Core/UUID.h>
#include <Storages/MergeTree/MarkRange.h>

namespace DB
{

/// A destination for query-condition-cache writes: marks proven to contain no matching rows for a
/// (table, part, predicate). Implemented by the authoritative QueryConditionCache and, on stateless
/// workers, by QueryConditionCacheDelta (which buffers them for shipping to the coordinator).
class IQueryConditionCacheSink
{
public:
    virtual ~IQueryConditionCacheSink() = default;

    virtual void write(
        const UUID & table_id, const String & part_name, UInt64 condition_hash, const String & condition,
        const MarkRanges & mark_ranges, size_t marks_count, bool has_final_mark) = 0;
};

using QueryConditionCacheSinkPtr = std::shared_ptr<IQueryConditionCacheSink>;

}
