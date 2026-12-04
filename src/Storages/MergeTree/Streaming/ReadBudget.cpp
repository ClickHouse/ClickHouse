#include <Storages/MergeTree/Streaming/ReadBudget.h>

#include <QueryPipeline/StreamLocalLimits.h>

namespace DB
{

namespace
{

UInt64 minLimit(UInt64 current, UInt64 limit)
{
    if (limit != 0 && (current == 0 || limit < current))
        return limit;

    return current;
}

SizeLimits getReadLimits(const SelectQueryInfo & query_info)
{
    SizeLimits result;
    if (!query_info.storage_limits)
        return result;

    for (const auto & limits : *query_info.storage_limits)
    {
        result.max_rows = minLimit(result.max_rows, limits.local_limits.size_limits.max_rows);
        result.max_bytes = minLimit(result.max_bytes, limits.local_limits.size_limits.max_bytes);
    }

    return result;
}

}

ReadBudget::ReadBudget(SizeLimits limits_)
    : limits(limits_)
{
}

bool ReadBudget::tryAccount(UInt64 rows, UInt64 bytes)
{
    std::lock_guard lock(mutex);

    const bool is_first_part = accounted_rows == 0 && accounted_bytes == 0;
    const bool fits_rows = limits.max_rows == 0 || accounted_rows + rows <= limits.max_rows;
    const bool fits_bytes = limits.max_bytes == 0 || accounted_bytes + bytes <= limits.max_bytes;

    const bool is_accounted = is_first_part || (fits_rows && fits_bytes);
    if (is_accounted)
    {
        accounted_rows += rows;
        accounted_bytes += bytes;
    }

    return is_accounted;
}

ReadBudgetPtr tryCreateReadBudget(const SelectQueryInfo & query_info)
{
    const auto limits = getReadLimits(query_info);
    if (limits.hasLimits())
        return std::make_shared<ReadBudget>(limits);

    return nullptr;
}

}
