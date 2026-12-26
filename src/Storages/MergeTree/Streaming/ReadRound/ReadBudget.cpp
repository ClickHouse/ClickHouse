#include <Storages/MergeTree/Streaming/ReadRound/ReadBudget.h>

#include <Interpreters/Context.h>
#include <Interpreters/ProcessList.h>

#include <QueryPipeline/StreamLocalLimits.h>

#include <algorithm>
#include <utility>

namespace DB
{

namespace ErrorCodes
{
    extern const int TOO_MANY_ROWS;
    extern const int TOO_MANY_BYTES;
}

namespace
{

constexpr UInt64 max_remaining_time_ms = 24 * 60 * 60 * 1000;

struct ReadSize
{
    UInt64 rows = 0;
    UInt64 bytes = 0;
};

std::shared_ptr<const StorageLimitsList> getLimitsOrEmpty(std::shared_ptr<const StorageLimitsList> limits)
{
    if (limits)
        return limits;
    else
        return std::make_shared<const StorageLimitsList>();
}

std::optional<UInt64> getTimeLimitUs(const StorageLimitsList & limits)
{
    std::optional<UInt64> time_limit_us;
    for (const auto & level : limits)
    {
        const auto level_time_limit_us = static_cast<UInt64>(level.local_limits.speed_limits.max_execution_time.totalMicroseconds());
        const bool is_nearest = level_time_limit_us != 0 && (!time_limit_us.has_value() || level_time_limit_us < *time_limit_us);
        if (is_nearest)
            time_limit_us = level_time_limit_us;
    }

    return time_limit_us;
}

ReadSize getPromisedSize(const QueryStatusPtr & query_status)
{
    if (!query_status)
        return {};

    const auto progress_in = query_status->getProgressIn();
    return ReadSize{.rows = progress_in.total_rows_to_read, .bytes = progress_in.total_bytes_to_read};
}

bool isSizeLimitReached(const StorageLimitsList & limits, const ReadSize & promised)
{
    bool is_reached = false;
    for (const auto & level : limits)
    {
        is_reached = is_reached || !level.local_limits.size_limits.check(
            promised.rows, promised.bytes, "rows or bytes to read", ErrorCodes::TOO_MANY_ROWS, ErrorCodes::TOO_MANY_BYTES);
        is_reached = is_reached || !level.leaf_limits.check(
            promised.rows, promised.bytes, "rows or bytes to read on leaf node", ErrorCodes::TOO_MANY_ROWS, ErrorCodes::TOO_MANY_BYTES);
    }

    return is_reached;
}

Stopwatch makeExecutionStopwatch(const QueryStatusPtr & query_status)
{
    if (query_status)
        return Stopwatch(CLOCK_MONOTONIC, query_status->getExecutionStartTime(), /*is_running_=*/true);
    else
        return Stopwatch(CLOCK_MONOTONIC);
}

bool isTimeLimitReached(const StorageLimitsList & limits, UInt64 elapsed_ns)
{
    bool is_reached = false;
    for (const auto & level : limits)
        is_reached = is_reached || !level.local_limits.speed_limits.checkTimeLimit(elapsed_ns, level.local_limits.timeout_overflow_mode);

    return is_reached;
}

}

ReadBudget::ReadBudget(const ContextPtr & context, std::shared_ptr<const StorageLimitsList> limits_, WakeupFdPtr wake)
    : limits(getLimitsOrEmpty(std::move(limits_)))
    , time_limit_us(getTimeLimitUs(*limits))
    , watch(makeExecutionStopwatch(context->getProcessListElement()))
{
    progress.setProgressCallback(context->getProgressCallback());
    progress.setQuota(context->getQuota());
    progress.setNormalizedQueryHash(context->getNormalizedQueryHash());
    progress.setProcessListElement(context->getProcessListElement());

    if (const auto query_status = progress.getProcessListElement())
        query_status->addReadLimitWakeup(std::move(wake));
}

bool ReadBudget::tryAccount(UInt64 rows, UInt64 bytes)
{
    if (isExhausted())
        return false;

    progress.addTotalRowsApprox(rows);
    progress.addTotalBytes(bytes);
    is_exhausted = isExhausted();
    return true;
}

bool ReadBudget::isExhausted()
{
    if (is_exhausted)
        return true;

    const auto query_status = progress.getProcessListElement();
    const bool is_query_killed = !progress.onProgress(0, 0, /*storage_limits=*/{});
    is_exhausted = is_query_killed
        || isSizeLimitReached(*limits, getPromisedSize(query_status))
        || isTimeLimitReached(*limits, watch.elapsedNanoseconds());

    if (is_exhausted && query_status)
        query_status->notifyReadLimitReached();

    return is_exhausted;
}

std::optional<Int64> ReadBudget::getRemainingTimeMs() const
{
    const bool is_time_limit_ahead = time_limit_us.has_value() && !is_exhausted;
    if (!is_time_limit_ahead)
        return std::nullopt;

    const UInt64 elapsed_us = watch.elapsedMicroseconds();
    if (elapsed_us > *time_limit_us)
        return 0;
    else
        return static_cast<Int64>(std::min<UInt64>((*time_limit_us - elapsed_us) / 1000 + 1, max_remaining_time_ms));
}

}
