#include <Processors/Formats/Impl/Parquet/ReadCommon.h>

#include <Common/futex.h>
#include <Formats/FormatParserSharedResources.h>

namespace DB::Parquet
{

namespace
{

constexpr double latency_growth_per_read = 1.002;
constexpr size_t min_bytes_for_bandwidth_sample = 256 << 10;
constexpr double min_transfer_seconds = 1e-6;
constexpr double bandwidth_weight = 0.25;
constexpr size_t min_latency_samples = 4;
constexpr size_t min_bandwidth_samples = 2;

}

void RemoteReadCostModel::addRead(size_t bytes, double total_seconds, double first_byte_seconds)
{
    std::lock_guard lock(mutex);
    latency = latency_samples ? std::min(latency * latency_growth_per_read, first_byte_seconds) : first_byte_seconds;
    ++latency_samples;
    large_read_latency *= latency_growth_per_read;
    if (bytes >= min_bytes_for_bandwidth_sample)
    {
        large_read_latency = large_read_latency_samples ? std::min(large_read_latency, first_byte_seconds) : first_byte_seconds;
        ++large_read_latency_samples;
        /// A store may read the start of a large range before it sends the first byte, so that the first byte of large reads
        /// comes later than of small ones. That extra time is transfer time.
        double transfer_seconds = total_seconds - first_byte_seconds;
        if (large_read_latency_samples >= min_latency_samples)
            transfer_seconds += large_read_latency - latency;
        if (transfer_seconds > min_transfer_seconds)
        {
            const double rate = static_cast<double>(bytes) / transfer_seconds;
            bandwidth = bandwidth_samples ? bandwidth_weight * rate + (1 - bandwidth_weight) * bandwidth : rate;
            ++bandwidth_samples;
        }
    }
    if (latency_samples >= min_latency_samples && bandwidth_samples >= min_bandwidth_samples)
        break_even_gap.store(static_cast<size_t>(std::min(latency * bandwidth, 1e15)), std::memory_order_relaxed);
}

SharedResourcesExt::Limits SharedResourcesExt::getLimitsPerReader(const FormatParserSharedResources & parser_shared_resources, double fraction)
{
    const SharedResourcesExt & ext = *static_cast<const SharedResourcesExt *>(parser_shared_resources.opaque.get());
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
