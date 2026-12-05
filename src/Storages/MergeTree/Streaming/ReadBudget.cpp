#include <Storages/MergeTree/Streaming/ReadBudget.h>

#include <Interpreters/Context.h>

#include <QueryPipeline/StreamLocalLimits.h>

#include <utility>

namespace DB
{

namespace
{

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
        if (level.local_limits.size_limits.hasLimits())
            return true;

    return false;
}

}

ReadBudget::ReadBudget(const ContextPtr & context, std::shared_ptr<const StorageLimitsList> limits_)
    : limits(getLimitsOrEmpty(std::move(limits_)))
    , has_limits(hasSizeLimits(*limits))
{
    progress.setProgressCallback(context->getProgressCallback());
    progress.setQuota(context->getQuota());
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

    is_exhausted = !progress.onProgress(rows, bytes, *limits);
    return true;
}

bool ReadBudget::isExhausted()
{
    if (is_exhausted)
        return true;

    is_exhausted = !progress.onProgress(0, 0, *limits);
    return is_exhausted;
}

}
