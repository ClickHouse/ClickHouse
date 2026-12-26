#include <Storages/MergeTree/Streaming/ReadRound/ReadBudget.h>

#include <Interpreters/Context.h>
#include <Interpreters/ProcessList.h>

#include <QueryPipeline/StreamLocalLimits.h>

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

bool hasSizeLimits(const StorageLimitsList & limits)
{
    for (const auto & level : limits)
        if (level.local_limits.size_limits.hasLimits() || level.leaf_limits.hasLimits())
            return true;

    return false;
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

}

ReadBudget::ReadBudget(const ContextPtr & context, std::shared_ptr<const StorageLimitsList> limits_)
    : limits(getLimitsOrEmpty(std::move(limits_)))
    , has_limits(hasSizeLimits(*limits))
{
    progress.setProgressCallback(context->getProgressCallback());
    progress.setQuota(context->getQuota(), context->isQuotaAccountedByCaller());
    progress.setNormalizedQueryHash(context->getNormalizedQueryHash());
    progress.setProcessListElement(context->getProcessListElement());
}

bool ReadBudget::hasLimits() const
{
    return has_limits;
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

    const bool is_query_killed = !progress.onProgress(0, 0, /*storage_limits=*/{});
    is_exhausted = is_query_killed || isSizeLimitReached(*limits, getPromisedSize(progress.getProcessListElement()));
    return is_exhausted;
}

}
