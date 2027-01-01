#include <Functions/TensorEngine.h>

#if USE_TENSOR_ENGINE

#include <Common/CurrentMetrics.h>
#include <Common/CurrentThread.h>
#include <Common/ProfileEvents.h>
#include <Common/ThreadStatus.h>

#include <mutex>


namespace CurrentMetrics
{
    extern const Metric TensorGraphGPUWeightBytes;
}

namespace ProfileEvents
{
    extern const Event TensorGraphCalls;
    extern const Event TensorGraphPeakHostBytes;
    extern const Event TensorGraphPeakGPUBytes;
}

namespace DB::TensorEngine
{

namespace
{

std::mutex memory_mutex;

/// The events only add up, so the counter of the query is increased to the new maximum.
void raiseTo(ProfileEvents::Counters & query_counters, ProfileEvents::Event event, UInt64 bytes)
{
    const UInt64 previous = query_counters[event];
    if (bytes > previous)
        ProfileEvents::increment(event, bytes - previous);
}

}

void updateGPUWeightBytes()
{
    /// Under the lock, a value that was read earlier cannot replace a later one.
    const std::lock_guard lock(memory_mutex);
    CurrentMetrics::set(CurrentMetrics::TensorGraphGPUWeightBytes, te_device_constant_bytes());
}

int32_t recordMemory(int32_t code)
{
    ProfileEvents::increment(ProfileEvents::TensorGraphCalls);
    const te_memory memory = te_last_call_memory();
    if (auto group = CurrentThread::getGroup())
    {
        /// The counters of a nested group, for example of a materialized view, are a part of those of the query.
        while (auto parent = group->getParent())
            group = parent;
        const std::lock_guard lock(memory_mutex);
        raiseTo(group->performance_counters, ProfileEvents::TensorGraphPeakHostBytes, memory.host_bytes);
        raiseTo(group->performance_counters, ProfileEvents::TensorGraphPeakGPUBytes, memory.device_bytes);
    }
    updateGPUWeightBytes();
    return code;
}

}

#endif
