#include <Storages/MergeTree/Streaming/ReadBudget.h>

#include <Interpreters/Context.h>

#include <QueryPipeline/StreamLocalLimits.h>

#include <utility>

namespace DB
{

namespace
{

bool hasReadLimits(const SelectQueryInfo & query_info)
{
    if (!query_info.storage_limits)
        return false;

    for (const auto & limits : *query_info.storage_limits)
        if (limits.local_limits.size_limits.hasLimits())
            return true;

    return false;
}

bool isLimitReached(ReadProgressCallback & progress, const StorageLimitsList & limits)
{
    return !progress.onProgress(0, 0, limits);
}

}

ReadBudget::ReadBudget(const ContextPtr & context, std::shared_ptr<const StorageLimitsList> limits_)
    : limits(std::move(limits_))
{
    progress.setProgressCallback(context->getProgressCallback());
    progress.setQuota(context->getQuota());
    progress.setNormalizedQueryHash(context->getNormalizedQueryHash());
    progress.setProcessListElement(context->getProcessListElement());
}

bool ReadBudget::tryAccount(UInt64 rows, UInt64 bytes)
{
    std::lock_guard lock(mutex);

    if (is_exhausted)
        return false;

    is_exhausted = !progress.onProgress(rows, bytes, *limits);
    return true;
}

bool ReadBudget::isExhausted()
{
    std::lock_guard lock(mutex);

    if (is_exhausted)
        return true;

    is_exhausted = isLimitReached(progress, *limits);
    return is_exhausted;
}

ReadBudgetPtr tryCreateReadBudget(const SelectQueryInfo & query_info, const ContextPtr & context)
{
    const bool has_query_status = context->getProcessListElement() != nullptr;
    if (hasReadLimits(query_info) && has_query_status)
        return std::make_shared<ReadBudget>(context, query_info.storage_limits);

    return nullptr;
}

}
