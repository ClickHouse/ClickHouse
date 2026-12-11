#pragma once

#include <Processors/IProcessor.h>
#include <Common/ListWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/Wyrd/Facade/Atomic.h>
#include <Common/Wyrd/Facade/Mutex.h>

namespace DB
{

namespace Runtime::V2
{

class ProcessorsLifecycle
{
    struct Group
    {
        Processors processors;
        size_t unfinished = 0;
    };

public:
    ProcessorsLifecycle();

    void submitForRemoval(const Processors & processors);
    void markFinished(const VectorWithMemoryTracking<IProcessor *> & processors);

    [[nodiscard]] size_t finishedCount() const;
    [[nodiscard]] bool hasReadyForRemoval() const;
    Processors takeReadyForRemoval();

private:
    mutable Wyrd::Mutex mutex;
    ListWithMemoryTracking<Group> groups;
    UnorderedMapWithMemoryTracking<const IProcessor *, Group *> pending_finish_groups;
    UnorderedSetWithMemoryTracking<const IProcessor *> finished_processors;
    Wyrd::Atomic<size_t> ready_groups{0};
    Wyrd::Atomic<size_t> finished_total{0};
};

}

}
