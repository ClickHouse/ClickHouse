#include <Processors/Executors/Runtime/V2/Pipeline/PipelineWarden.h>
#include <Common/Wyrd/Facade/SpinWait.h>

#include <mutex>

namespace DB
{

namespace Runtime::V2
{

namespace
{

void waitUntilFree(const Wyrd::Atomic<UInt32> & flag)
{
    Wyrd::SpinWait spin_wait;
    while (flag.load() != 0)
        spin_wait.spin();
}

}

PipelineAccessor::PipelineAccessor(PipelineWarden & warden_, size_t index)
    : warden(warden_)
{
    Wyrd::setName(is_shared, "pipeline.accessor[{}].is_shared", index);
}

void PipelineAccessor::lock()
{
    Wyrd::SpinWait spin_wait;
    UInt32 expected = 0;
    while (!warden.is_unique.compare_exchange_weak(expected, 1))
    {
        spin_wait.spin();
        expected = 0;
    }

    for (const PipelineAccessor & other : warden.accessors)
        waitUntilFree(other.is_shared);
}

void PipelineAccessor::unlock()
{
    warden.is_unique.store(0);
}

void PipelineAccessor::lock_shared()
{
    while (true)
    {
        is_shared.store(1);
        if (warden.is_unique.load() == 0)
            return;

        is_shared.store(0);
        waitUntilFree(warden.is_unique);
    }
}

void PipelineAccessor::unlock_shared()
{
    is_shared.store(0);
}

PipelineWarden::PipelineWarden()
{
    Wyrd::setName(is_unique, "pipeline.warden.is_unique");
    accessors.emplace_back(*this, accessors.size());
}

PipelineAccessor & PipelineWarden::createAccessor()
{
    const std::lock_guard lock(accessors.front());
    return accessors.emplace_back(*this, accessors.size());
}

}

}
