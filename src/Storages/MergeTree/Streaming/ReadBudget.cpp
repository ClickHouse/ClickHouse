#include <Storages/MergeTree/Streaming/ReadBudget.h>

#include <QueryPipeline/StreamLocalLimits.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int TOO_MANY_ROWS;
    extern const int TOO_MANY_BYTES;
}

namespace
{

UInt64 minLimit(UInt64 current, UInt64 limit)
{
    if (limit != 0 && (current == 0 || limit < current))
        return limit;

    return current;
}

SizeLimits getReadLimits(const SelectQueryInfo & query_info, OverflowMode overflow_mode)
{
    SizeLimits result(0, 0, overflow_mode);
    if (!query_info.storage_limits)
        return result;

    for (const auto & limits : *query_info.storage_limits)
    {
        const auto & size_limits = limits.local_limits.size_limits;
        if (size_limits.overflow_mode != overflow_mode)
            continue;

        result.max_rows = minLimit(result.max_rows, size_limits.max_rows);
        result.max_bytes = minLimit(result.max_bytes, size_limits.max_bytes);
    }

    return result;
}

bool fitsLimits(const SizeLimits & limits, UInt64 accounted_rows, UInt64 accounted_bytes, UInt64 rows, UInt64 bytes)
{
    const bool is_first_part = accounted_rows == 0 && accounted_bytes == 0;
    const bool fits_rows = limits.max_rows == 0 || accounted_rows + rows <= limits.max_rows;
    const bool fits_bytes = limits.max_bytes == 0 || accounted_bytes + bytes <= limits.max_bytes;
    return is_first_part || (fits_rows && fits_bytes);
}

}

ReadBudget::ReadBudget(SizeLimits break_limits_, SizeLimits throw_limits_)
    : break_limits(break_limits_)
    , throw_limits(throw_limits_)
{
}

bool ReadBudget::canAccount(UInt64 rows, UInt64 bytes) const
{
    std::lock_guard lock(mutex);
    return fitsLimits(break_limits, accounted_rows, accounted_bytes, rows, bytes);
}

bool ReadBudget::tryAccount(UInt64 rows, UInt64 bytes)
{
    std::lock_guard lock(mutex);

    const bool is_accounted = fitsLimits(break_limits, accounted_rows, accounted_bytes, rows, bytes);
    if (is_accounted)
    {
        throw_limits.check(accounted_rows + rows, accounted_bytes + bytes, "rows or bytes to read", ErrorCodes::TOO_MANY_ROWS, ErrorCodes::TOO_MANY_BYTES);
        accounted_rows += rows;
        accounted_bytes += bytes;
    }

    return is_accounted;
}

ReadBudgetPtr tryCreateReadBudget(const SelectQueryInfo & query_info)
{
    const auto break_limits = getReadLimits(query_info, OverflowMode::BREAK);
    const auto throw_limits = getReadLimits(query_info, OverflowMode::THROW);
    if (break_limits.hasLimits() || throw_limits.hasLimits())
        return std::make_shared<ReadBudget>(break_limits, throw_limits);

    return nullptr;
}

}
