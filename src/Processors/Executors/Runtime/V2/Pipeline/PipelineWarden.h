#pragma once

#include <Common/CacheLine.h>
#include <Common/ListWithMemoryTracking.h>
#include <Common/Wyrd/Facade/Atomic.h>
#include <base/types.h>

namespace DB
{

namespace Runtime::V2
{

class PipelineWarden;

/// The access of one thread to the pipeline, given by `PipelineWarden`.
class PipelineAccessor
{
public:
    PipelineAccessor(PipelineWarden & warden_, size_t index);

    void lock();
    void unlock();
    void lock_shared(); /// NOLINT(readability-identifier-naming)
    void unlock_shared(); /// NOLINT(readability-identifier-naming)

private:
    PipelineWarden & warden;
    alignas(2 * CH_CACHE_LINE_SIZE) Wyrd::Atomic<UInt32> is_shared = 0;
};

/// Lets many threads work with the pipeline at once and one thread change it alone.
class PipelineWarden
{
public:
    PipelineWarden();

    PipelineAccessor & createAccessor();

private:
    friend class PipelineAccessor;

    ListWithMemoryTracking<PipelineAccessor> accessors;
    alignas(2 * CH_CACHE_LINE_SIZE) Wyrd::Atomic<UInt32> is_unique = 0;
};

}

}
