#include <Processors/Formats/Impl/Parquet/ReadCommon.h>

#include <Common/futex.h>
#include <Formats/FormatParserSharedResources.h>

namespace DB::Parquet
{

SharedResourcesExt & SharedResourcesExt::get(const FormatParserSharedResources & parser_shared_resources)
{
    return *static_cast<SharedResourcesExt *>(parser_shared_resources.opaque.get());
}

SharedResourcesExt::Limits SharedResourcesExt::getLimitsPerReader(const FormatParserSharedResources & parser_shared_resources, double fraction)
{
    const SharedResourcesExt & ext = get(parser_shared_resources);
    fraction = getMemoryFractionPerReader(parser_shared_resources, fraction);
    return Limits {
        .memory_low_watermark = size_t(ext.total_memory_low_watermark * fraction),
        .memory_high_watermark = size_t(ext.total_memory_high_watermark * fraction),
        .parsing_threads = size_t(std::max(std::lround(parser_shared_resources.parsing_runner.getMaxThreads() * fraction + .5), 1l))};
}

double SharedResourcesExt::getMemoryFractionPerReader(const FormatParserSharedResources & parser_shared_resources, double fraction)
{
    size_t n = parser_shared_resources.num_streams.load(std::memory_order_relaxed);
    return fraction / static_cast<double>(std::max(n, size_t(1)));
}

#ifdef OS_LINUX

bool CompletionNotification::check() const
{
    return val.load(std::memory_order_acquire) == NOTIFIED;
}

void CompletionNotification::wait()
{
    UInt32 n = val.load(std::memory_order_acquire);
    if (n == NOTIFIED)
        return; // fast path
    if (n == EMPTY)
    {
        if (!val.compare_exchange_strong(n, WAITING))
        {
            if (n == NOTIFIED)
                return;
            chassert(n == WAITING);
        }
    }
    while (true)
    {
        futexWait(&val, WAITING);
        n = val.load();
        if (n == NOTIFIED)
            return;
        chassert(n == WAITING);
    }
}

void CompletionNotification::notify()
{
    UInt32 n = val.exchange(NOTIFIED);
    /// If there were no wait() calls before the notify() call, avoid the syscall.
    if (n == WAITING)
        futexWake(&val, INT32_MAX);
}

#else

bool CompletionNotification::check() const
{
    return notified.load();
}

void CompletionNotification::wait()
{
    if (!check())
        future.wait();
}

void CompletionNotification::notify()
{
    if (!notified.exchange(true))
        promise.set_value();
}

#endif

}
