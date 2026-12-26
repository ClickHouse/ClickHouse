#include <IO/S3/ReadCancellationScope.h>

#include <Common/CurrentThread.h>
#include <Common/FiberLocal.h>
#include <Common/ThreadStatus.h>
#include <IO/QueryReadCancellationException.h>
#include <Interpreters/Context.h>
#include <Interpreters/ProcessList.h>

#include <memory>

namespace DB::S3
{

namespace
{
constinit FiberLocal<bool, FiberLocalSlot::S3_READ_CANCELLATION_ENABLED> read_cancellation_enabled;

std::shared_ptr<QueryStatus> getQueryStatus()
{
    auto context = CurrentThread::tryGetQueryContext();
    return context ? context->getProcessListElementSafe() : nullptr;
}

std::shared_ptr<QueryStatus> getCancelledQuery(bool enabled)
{
    if (!enabled || ThreadStatus::QueryCancellationBlocker::isActive())
        return {};

    auto status = getQueryStatus();
    if (status && status->isKilled())
        return status;
    return {};
}
}

ReadCancellationScope::ReadCancellationScope(bool enabled)
    : previous(read_cancellation_enabled)
{
    read_cancellation_enabled = enabled;
}

ReadCancellationScope::~ReadCancellationScope()
{
    read_cancellation_enabled = previous;
}

bool ReadCancellationScope::isEnabled()
{
    return read_cancellation_enabled;
}

bool ReadCancellationScope::isSelect()
{
    const auto status = getQueryStatus();
    return status && status->getQueryKind() == IAST::QueryKind::Select;
}

bool ReadCancellationScope::isCancelled()
{
    return getCancelledQuery(isEnabled()) != nullptr;
}

void ReadCancellationScope::check(bool enabled)
{
    if (auto status = getCancelledQuery(enabled))
    {
        try
        {
            status->checkTimeLimit();
        }
        catch (const Exception & e)
        {
            throw QueryReadCancellationException(e);
        }
        catch (...)
        {
            throw QueryReadCancellationException(Exception(getCurrentExceptionCode(), "{}", getCurrentExceptionMessage(false)));
        }
    }
}
}
